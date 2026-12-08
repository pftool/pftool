#!/usr/bin/env python3
import time
import os
import sys
import getpass
import re
import random
from socket import gethostname
import syslog
import configparser
import socket
import subprocess
import threading
import traceback

MPI_REGEX_FILTER_PATTERN = " *[a-zA-Z0-9\.\-_]+:rank[0-9]+\.pftool:"

def stderr_filter(errpipe):
    try:
        mpiRE = re.compile(MPI_REGEX_FILTER_PATTERN)
        for rawline in errpipe:
            # filter any openmpi error messages
            line = rawline.decode('utf-8')
            if not mpiRE.match(line):
                sys.stderr.write(line)
    except:
        traceback.print_exc()


class PF:
    ROOT = os.path.abspath(os.path.dirname(__file__))
    ROOT = ROOT.split("/")[:-1]
    ROOT = "/".join(ROOT)
    BIN = os.path.join(ROOT, "bin")
    # Check environment to override pftool path
    PFTOOL = os.getenv('PFTOOL', os.path.join(BIN, "pftool"))
    CONFIG = os.getenv('PFTOOL_CONFIG', os.path.join(
        ROOT, "etc", "pftool.cfg"))


class Work:
    COPY = 0
    LS = 1
    COMPARE = 2


class Commands:
    def __init__(self):
        self.commands = []
        self.verbose = False
        self.conduit = False

    def __str__(self):
        return " ".join(self.commands)

    def add(self, command, *value):
        self.commands.append(str(command))
        for v in value:
            self.commands.append(str(v))

    def set_verbose(self):
        self.verbose = True

    def set_conduit(self):
        self.conduit = True

    def run(self):
        # start the command subprocess
        proc = subprocess.Popen(self.commands, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        # fire a separate thread for STDERR filtering
        ethread = threading.Thread(target=stderr_filter, args=(proc.stderr,))
        ethread.start()
        # initialize our regex sets and error dictionary
        errdict = {}
        mpiRE = re.compile(MPI_REGEX_FILTER_PATTERN)
        errprefixRE = re.compile(" *RANK +[0-9]+ *: *ERROR +([A-Z]+) *: *")
        fileRE = re.compile(" +'(/.*)'")
        offsetRE = re.compile(" offs [0-9]+ ")
        footerRE = re.compile(" *INFO +FOOTER +")
        conduitRE = re.compile(" *#CONDUIT-MSG ")
        # process stdout lines
        footer_seen = False
        for rawline in proc.stdout:
            # filter any openmpi error messages
            line = rawline.decode('utf-8')
            if not mpiRE.match(line) and (self.conduit  or  not conduitRE.match(line)):
                ematch = errprefixRE.match(line)
                if ematch is not None:
                    # establish error components from regexes
                    etype = ematch.group(1)
                    efile = fileRE.search(line)
                    if efile is not None:
                        efile = efile.group(1)
                    emsg = errprefixRE.sub("", line)
                    emsg = fileRE.sub("", emsg)
                    emsg = offsetRE.sub(" ", emsg)
                    emsg = emsg.rstrip()
                    # record error info in our dict
                    if etype not in errdict:
                        errdict[etype] = {}
                    if emsg not in errdict[etype]:
                        errdict[etype][emsg] = { "PRINTED": [], "HIDDEN": 0 }
                    if len(errdict[etype][emsg]["PRINTED"]) < 5:
                        sys.stdout.write(line)
                        errdict[etype][emsg]["PRINTED"].append(str(efile))
                    elif errdict[etype][emsg]["HIDDEN"] == 0:
                        if self.verbose:
                            sys.stdout.write(line)
                        else:
                            sys.stdout.write("FILTERING EXCESSIVE \"" + emsg + "\" ERROR OUTPUT\n")
                        errdict[etype][emsg]["HIDDEN"] += 1
                    else:
                        if self.verbose:
                            sys.stdout.write(line)
                        errdict[etype][emsg]["HIDDEN"] += 1
                else:
                    # omit unrecognized lines beyond pftool FOOTER
                    if footer_seen:
                        if "FOOTER" in line:
                            sys.stdout.write(line)
                    elif footerRE.match(line):
                        footer_seen = True
                        sys.stdout.write(line)
                    else:
                        sys.stdout.write(line)
        # await stderr term and possibly output error summary
        ethread.join()
        if errdict:
            sys.stderr.write("\n-------- ERROR SUMMARY --------\n")
            for etype in errdict:
                sys.stderr.write("\n" + etype + " ERRORS:\n")
                for emsg in errdict[etype]:
                    ecnt = len(errdict[etype][emsg]["PRINTED"]) + errdict[etype][emsg]["HIDDEN"]
                    sys.stderr.write("\t\"" + emsg + "\" ( " + str(ecnt) + " Errors ) for paths including...\n")
                    for efile in errdict[etype][emsg]["PRINTED"]:
                        sys.stderr.write("\t\t\"" + efile + "\"\n")
                    if errdict[etype][emsg]["HIDDEN"] > 0:
                        if self.verbose:
                            sys.stderr.write("\t\t... " + str(errdict[etype][emsg]["HIDDEN"]) + " additional, omitted errors ( SEE VERBOSE ERROR OUTPUT ABOVE )\n")
                        else:
                            sys.stderr.write("\t\t... " + str(errdict[etype][emsg]["HIDDEN"]) + " additional, omitted errors\n")
                    sys.stderr.write("\n")
        # return subprocess result
        return proc.wait()

def write_log(message, priority=syslog.LOG_ERR | syslog.LOG_USER):
    syslog.openlog("PFTOOL-LOG", syslog.LOG_PID |
                   syslog.LOG_CONS, syslog.LOG_USER)
    syslog.syslog(priority, message)
    syslog.closelog()


def get_fixed_source(source,symlinks):
    """
    Some input sources might need perceus things removed
    """
    src_full = []
    for i in source:
        if not symlinks:
            # just realpath the entire sting
            src_full.append(os.path.realpath(i))
        else:
            # want to realpath any parent dir, but not the entry itself
            ( headpath, tailpath ) = os.path.split(i.rstrip("/"))
            if not headpath: # no headpath -> no '/' in path
                # need to realpath cwd and append target entry
                src_full.append(os.path.realpath(".") + "/" + tailpath)
            else: # stripping trailing '/' chars ( above ) should mean we don't have to worry about empty tailpath
                src_full.append(os.path.realpath(headpath) + "/" + tailpath)
    src_fixed = []
    for i in src_full:
        if i.find("/var/lib/perceus/vnfs") != "-1":
            src_fixed.append(i.split('rootfs', 1)[-1])
        elif i in src_fixed:
            print( "Detected duplicate source path: \"" + i + "\" ( duplicate will be omitted )\n" )
        else:
            src_fixed.append(i)
    return src_fixed


def get_fixed_dest(dest,symlinks):
    dest_fixed = []
    dest_full = []

    if not symlinks:
        # just realpath the entire string
        dest_full.append(os.path.realpath(dest))
    else:
        # want to realpath any parent dir, but not the entry itself
        ( headpath, tailpath ) = os.path.split(dest.rstrip("/"))
        if not headpath: # no headpath -> no '/' in path
            # need to realpath cwd and append target entry
            dest_full.append(os.path.realpath(".") + "/" + tailpath)
        else: # stripping trailing '/' chars ( above ) should mean we don't have to worry about empty tailpath
            dest_full.append(os.path.realpath(headpath) + "/" + tailpath)

    for j in dest_full:
        if j.find("/var/lib/perceus/vnfs") != "-1":
            dest_fixed.append(j.split('rootfs', 1)[-1])
        else:
            dest_fixed.append(j)
    return dest_fixed


def get_jid():
    user = getpass.getuser()
    c = time.gmtime()

    time_id = "%d%d%d%d%d%d" % (c.tm_sec, c.tm_min, c.tm_hour, c.tm_mday,
                                c.tm_mon, c.tm_year)

    hostname = gethostname()
    jid = user+time_id+hostname
    return jid


def parse_config(options_path=PF.CONFIG):
    print(options_path)
    config = configparser.ConfigParser()
    config.read(options_path)
    return config


def findexec(executable, path=None):
    """
    Try to find 'executable' in the directories listed in 'path' (a
    string listing directories separated by 'os.pathsep'; defaults to
    os.environ['PATH']).  Returns the complete filename or None if not
    found
    """
    if executable[0] == os.pathsep and os.access(executable, os.X_OK):
        return executable

    if path is None:
        path = os.environ['PATH']
    paths = path.split(os.pathsep)

    for dir in paths:
        fullexec = os.path.join(dir, executable)
        # check if executable
        # TODO consider raising an exception here instead of return None
        if os.path.exists(fullexec) and os.access(fullexec, os.X_OK):
            return fullexec
    return None


def get_nodeallocation():
    """
    This function reads the environment to see if any variables
    are set that give an indication of what nodes/processes are
    currently allocated for the code running. The 2-tuple (nodelist,numprocs)
    is returned. If no allocation is set, then ([],0) is
    returned

    This function currently supports the MOAB (PBS_NODEFILE) and
    SLURM job control environments. Currently the SLURM environment
    take precedence over MOAB

    This function parses SLURM_JOB_NODELIST values such as:
      yfta03
      r-fta[04,12,20]
      cslic[1,2-4,7]
      lynx[02-04,07]s
    """

    nodelist = [] # the list of nodes in the allocation
    numprocs = 0  # total number of processors/processes for the job

    # check Environment for SLURM Job control variables
    try:
        slurm_nodes = os.environ['SLURM_JOB_NODELIST']
        # parse the node list variable
        for hostmatch in re.finditer("([a-zA-Z0-9.\-]*(\[([0-9\- ]+ *,? *)*\])?[a-zA-Z0-9.\-]*) *(, *|$)", slurm_nodes):
            #  examples of cases matched:
            #   'fta[03-06].localdomain , ' -> group1{'fta[03-06].localdomain'},group2{'[03-06]'}
            #   '[05,07,09]-node,'          -> group1{'[05,07,09]-node'}       ,group2{'[05,07,09]'}
            #   'fta01'                     -> group1{'fta01'}
            # unfortunately also seems to match empty string at EOL, hence this check
            if hostmatch.group(0) == "": continue
            if hostmatch.group(2) is not None:
                # parse range syntax
                for rangematch in re.finditer("([0-9]+)( *- *([0-9]+))? *(, *|\])", hostmatch.group(2)):
                    if rangematch.group(3) is not None:
                        digits = len(rangematch.group(1))
                        for i in range(int(rangematch.group(1)), int(rangematch.group(3))+1):
                            # append all values in the listed range, respecting the digit length of the first value
                            nodelist.append(hostmatch.group(1).replace(hostmatch.group(2), "%0*d" % (digits, i)))
                    else:
                        # just a comma-separated value, no value range
                        nodelist.append(hostmatch.group(1).replace(hostmatch.group(2), rangematch.group(1)))
            else:
                # no range syntax, just append hostname
                nodelist.append(hostmatch.group(1))
    except KeyError:
        nodelist = []
    try:
        numprocs = len(nodelist) * int(os.environ['SLURM_CPUS_ON_NODE'])
    except KeyError:
        numprocs = 0


    # SLURM was a no-go try MOAB
    if not nodelist and numprocs == 0:
        try:
            moab_nodes = os.environ['PBS_NODEFILE']
            if not os.path.exists(moab_nodes):
                raise KeyError
            n_fd = open(moab_nodes, 'r')
            n_line = n_fd.readline()
            # each line should be a node name
            while n_line != "":
                n_line = n_line.strip()
                if n_line not in nodelist:
                    # WARNING: this does a sequencial search over nodelist
                    nodelist.append(n_line)
                # total number of processors/processes are
                # the number of lines in the file
                numprocs = numprocs + 1
                n_line = n_fd.readline()
            n_fd.close()
        except KeyError:
            nodelist = []
            numprocs = 0

    return(nodelist, numprocs)


def is_ssh_running(host):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(.1)

    try:
        s.connect((host, 22))
        reachable = True
    except socket.error:
        reachable = False
    s.close()
    return reachable

def is_fta_booted(host):
    reachable = True
    try:
        output = subprocess.check_output(['/usr/bin/ssh', '-oConnectTimeout=3', '-oConnectionAttempts=1', host, '/bin/bash --norc --noprofile -c "mount -t fuse.marfs-fuse | wc -l"'], stderr=subprocess.DEVNULL)
        if int(output) < 1:
            reachable = False
    except:
        reachable = False
    return reachable

class Config:
    def __init__(self, prog_name):
        config = configparser.ConfigParser()
        config.read(PF.CONFIG)
        try:
            self.config_procs = int(config.get("num_procs", prog_name))
            self.min_per_node = int(config.get("num_procs", "min_per_node"))
            self.logging = config.getboolean("environment", "logging")
            self.mpirun = config.get("environment", "mpirun")
            self.parallel_dest = config.getboolean(
                "environment", "parallel_dest")
            self.direct_io_read = config.getboolean("environment", "direct_io_read")
            self.direct_io_write = config.getboolean("environment", "direct_io_write")
            # at some point write size chunk_at and chunk_size were optional
            # that is no longer the case
            self.write_size = config.get("options", "writesize")
            self.chunk_at = config.get("options", "chunk_at")
            self.chunk_size = config.get("options", "chunksize")
            # Prefer getting a nodelist from a WLM manager like SLURM
            # Fall back on the nodes set to ON in pftool.cfg
            nodelist, total_procs = get_nodeallocation()
            # print( ("NodeAllocationList{%d}: " % len(nodelist))+",".join(nodelist))
            # print( "AllocationProcs: %d" % total_procs )
            try:
                if nodelist:
                    self.node_list = nodelist
                else:
                    # get hosts from node list in pftool.cfg
                    nodes = config.items("active_nodes")
                    nodelist = [x[0].lower() for x in
                                [x for x in nodes if x[1] == "ON"]]
                # check if our hosts are reachable regardless of host generation method
                up_host = []
                for host in nodelist:
                        if config.getboolean("environment", "fta_check"):
                            if is_fta_booted(host):
                                up_host.append(host)
                        else:
                            if is_ssh_running(host):
                                up_host.append(host)
                if len(up_host) == 0:
                    raise ValueError(f"Need at least 1 node to run.")
                # shuffle starting host to keep memory pressure off of the first node
                random.shuffle(up_host)
                self.node_list = up_host

                if total_procs != 0:
                    self.total_procs = total_procs
                else:
                    # We want to meet the minimum per node for processes
                    calc_procs = self.min_per_node * len(up_host)
                    # pftool requires 4 processes minimum
                    if calc_procs < 4:
                        calc_procs = 4
                    procs = (calc_procs, self.config_procs)
                    procs = max(procs)
                    self.total_procs = procs
            except BaseException as e:
                print(e)
                sys.exit(
                    "Need at least one node in config " +
                    "file set to on (e.g. localhost: ON)")
        except configparser.NoOptionError as e:
            print(e)
            sys.exit("Config read error. Missing a value.")
