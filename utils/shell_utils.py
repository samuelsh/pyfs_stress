import os
import random
import shlex
import subprocess
from string import printable, digits, ascii_letters

__author__ = 'samuels'

QA_BASHLIB_PATH = os.environ.get("QA_BASHLIB_PATH", "/opt/qa/qa-bashlib/qa-bashlib.sh")
PARAMS_FUNCTIONS = os.environ.get("QA_PARAMS_FUNCTIONS", "/opt/qa/qa-functions/6.0-params-functions.sh")
GLOBAL_SSH_PATH = os.environ.get("QA_GLOBAL_SSH_PATH", "/opt/qa/qa-util-scripts/global_ssh")
SSH_PATH = os.environ.get("SSH_PATH", "ssh")


class StringUtils:
    def __init__(self):
        pass

    @staticmethod
    def get_random_string(length):
        return ''.join(random.choice(printable) for _ in range(length))

    @staticmethod
    def get_random_string_nospec(length):
        return ''.join(random.choice(digits + ascii_letters) for _ in range(length))

    @staticmethod
    def random_string_generator():
        while 1:
            yield ''.join(random.choice(digits + ascii_letters) for _ in range(random.randint(16, 64)))

    @staticmethod
    def string_from_file_generator(file_names):
        while 1:
            for file_name in file_names:
                yield file_name.rstrip('\n')


class ShellUtils:
    def __init__(self):
        pass

    @staticmethod
    def pipe_grep(source_process, grep_pattern):
        p2 = subprocess.Popen(["grep", grep_pattern], stdin=source_process.stdout, stdout=subprocess.PIPE)
        source_process.stdout.close()  # Allow source_process to receive a SIGPIPE if p2 exits.
        output = p2.communicate()[0]
        return output.strip()

    @staticmethod
    def run_bash_function(library_path, function_name, params):
        params = shlex.split('"source %s; %s %s"' % (library_path, function_name, params))
        cmdline = ['bash', '-c'] + params
        p = subprocess.Popen(cmdline,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        stdout, stderr = p.communicate()
        if p.returncode != 0:
            raise RuntimeError("'%s' failed, error code: '%s', stdout: '%s', stderr: '%s'" % (
                ' '.join(cmdline), p.returncode, stdout.rstrip(), stderr.rstrip()))
        return stdout.strip()  # This is the stdout from the shell command

    @staticmethod
    def run_remote_bash_function(remote_host, library_path, function_name, params):
        cmdline = ['ssh', '-nx', remote_host, 'bash', '-c', '. %s; %s %s' % (library_path, function_name, params)]
        p = subprocess.Popen(cmdline,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        stdout, stderr = p.communicate()
        if p.returncode != 0:
            raise RuntimeError("%r failed, status code %s stdout %r stderr %r" % (
                function_name, p.returncode, stdout, stderr))
        return stdout.strip()  # This is the stdout from the shell command

    @staticmethod
    def run_shell_script(script, params, stdout=True):
        f_null = open(os.devnull, 'w')
        cmdline = [script]
        cmdline = cmdline + params.split(' ')
        if not stdout:
            p = subprocess.call(cmdline, stdout=f_null)
        else:
            p = subprocess.call(cmdline)
        return p

    @staticmethod
    def run_shell_script_remote(remote_host, script, params, stdout=True):
        f_null = open(os.devnull, 'w')
        if not stdout:
            p = subprocess.call(['ssh', '-nx', remote_host, script, params], stdout=f_null)
        else:
            p = subprocess.call(['ssh', '-nx', remote_host, script, params])
        return p

    @staticmethod
    def run_shell_command(cmd, params, stdout=subprocess.PIPE, sudo=False):
        cmdline = ("sudo " if sudo else "") + cmd + " " + params
        cmdline = shlex.split(cmdline)
        p = subprocess.Popen(cmdline, stdout=stdout, stderr=subprocess.PIPE)
        stdout, stderr = p.communicate()
        if p.returncode != 0:
            raise RuntimeError("'%s' failed, error code: %d stdout: '%s' stderr: '%s'" % (
                ' '.join(cmdline), p.returncode, stdout, stderr.rstrip()))
        return stdout.strip()  # This is the stdout from the shell command

    @staticmethod
    def get_shell_remote_command(remote_host, remote_cmd):
        """
        :rtype: subprocess.Popen
        """
        p = subprocess.Popen([SSH_PATH, '-nx', remote_host, remote_cmd], stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE)
        return p

    @staticmethod
    def run_shell_remote_command(remote_host, remote_cmd):
        remote_cmd = remote_cmd.split(' ')
        p = subprocess.Popen([SSH_PATH, '-o ConnectTimeout=30', '-o BatchMode=yes', '-o StrictHostKeyChecking=no',
                              remote_host] + remote_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        stdout, stderr = p.communicate()
        if p.returncode != 0:
            raise RuntimeError("%r failed, status code %s stdout %r stderr %r" % (
                remote_cmd, p.returncode, stdout, stderr))
        return stdout.strip()  # This is the stdout from the shell command

    @staticmethod
    def run_shell_remote_command_multiline(remote_host, remote_cmd):
        p = subprocess.Popen(['ssh', '-nx', remote_host, remote_cmd], stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE)
        stdout, stderr = p.communicate()
        if p.returncode != 0:
            raise RuntimeError("%r failed, status code %s stdout %r stderr %r" % (
                remote_cmd, p.returncode, stdout, stderr))
        return stdout.splitlines()  # This is the stdout from the shell command

    @staticmethod
    def run_shell_remote_command_background(remote_host, remote_cmd):
        full_remote_cmd = [SSH_PATH, '-o ConnectTimeout=30', '-o BatchMode=yes', '-o StrictHostKeyChecking=no',
                           remote_host, remote_cmd]
        subprocess.Popen(full_remote_cmd)

    @staticmethod
    def run_shell_remote_command_no_exception(remote_host, remote_cmd):
        p = subprocess.Popen(['ssh', '-o ConnectTimeout=30', '-o BatchMode=yes', '-o StrictHostKeyChecking=no',
                              remote_host, remote_cmd], stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE)
        p.communicate()
        if p.returncode != 0:
            return False  # This is the stdout from the shell command
        return True


class FSUtils:
    def __init__(self):
        pass

    @staticmethod
    def get_disd(cluster, filename):
        return ShellUtils.run_shell_remote_command(cluster, "fscat -z %s" % filename)

    @staticmethod
    def get_fsid(cluster, vol_name):
        return ShellUtils.run_shell_remote_command(cluster, "volctl get-id %s" % vol_name)

    @staticmethod
    def get_disd(cluster, filename):
        return ShellUtils.run_shell_remote_command(cluster, "fscat -z %s" % filename)

    @staticmethod
    def get_file_path_on_cluster(cluster, dsid):
        return ShellUtils.run_shell_remote_command(cluster, "id2name %s" % dsid).split(' ')[2]

    @staticmethod
    def get_data_pattern():
        pass

    @staticmethod
    def is_deduped(cluster, fullpath):
        """
        :param fullpath:string
        :param cluster: string
        :return: boolean
        """
        outp = ShellUtils.run_bash_function(QA_BASHLIB_PATH, "is_deduped", "%s %s" % (cluster, fullpath))
        if outp == "fully deduped":
            return True
        else:
            return False

    @staticmethod
    def is_rehydrated(cluster, fullpath):
        """
        :param fullpath:string
        :param cluster: string
        :return: boolean
        """
        outp = ShellUtils.run_bash_function(QA_BASHLIB_PATH, "is_rehydrated", "%s %s" % (cluster, fullpath))
        if outp == "rehydrated":
            return True
        else:
            return False

    @staticmethod
    def mount_fsd(cluster, export_dir, nof_nodes, domains, mtype, prefix, fs_version=6):
        """
        :type cluster: str
        :type export_dir: str
        :type nof_nodes: int
        :type domains: int
        :type mtype: str
        :type prefix: str
        :type fs_version: str
        :rtype: bool

        """
        outp = ShellUtils.run_bash_function(QA_BASHLIB_PATH, "mount_fsd", "%s %s %s %s %s %s %s %s" % (
            export_dir, cluster, nof_nodes, domains, mtype, prefix, 0, fs_version))
        if "Exception" in outp:
            return True
        else:
            return False

    @staticmethod
    def get_active_nodes_num(cluster):
        """
        :param cluster: string
        :return: int
        """
        return ShellUtils.run_bash_function(PARAMS_FUNCTIONS, "get_active_nodes", cluster).count('node')

    @staticmethod
    def get_domains_num(cluster):
        """
        :rtype: int
        :type cluster: str
        :return: int
        """
        return int(ShellUtils.run_shell_remote_command(cluster, 'getparam params.fs.config.instances'))

    @staticmethod
    def run_fsctl_clusterwide_command(cluster, nodes, fsds, cmd):
        """
        :type cluster: str
        :type nodes: int
        :type fsds: int
        :type cmd: str
        :return:
        """
        for i in range(nodes):
            for j in range(fsds):
                ShellUtils.run_shell_remote_command("node%d.%s" % (i, cluster), "fsctl %d %s" % (j, cmd))


def mount(server, export, mount_point, mtype):
    try:
        ShellUtils.run_shell_command("mount", "-o,nfsvers={0},{1}:/{2},{3}".format(mtype, server, export, mount_point))
    except OSError:
        return False
    return True


def umount(mount_point):
    try:
        ShellUtils.run_shell_command("umount", "-fl {0}".format(mount_point))
    except OSError:
        return False
    return True


def touch(fname, times=None):
    with open(fname, 'a'):
        os.utime(fname, times)
