import json
import os

import errno
import random
import socket

import sys

import time

sys.path.append(os.path.join(os.path.dirname(__file__), '..'))
from logger import server_logger
from utils import shell_utils
from utils import ip_utils
from config import DYNAMO_PATH

__author__ = "samuel (c)"

MOUNT_BASE = "/mnt"
NUMBER_OF_RETRIES = 3


class Mounter:
    def __init__(self, server, export, mount_type, prefix, do_umount=True, **kwargs):
        self.prefix = prefix
        self.mount_type = mount_type
        self.server = server
        self.export = export
        self.mount_points = []
        self.logger = None
        self.num_of_retries = NUMBER_OF_RETRIES
        self.sudo = True
        self.do_umount = do_umount

        if 'logger' in kwargs:
            self.logger = kwargs['logger']
        else:
            self.logger = server_logger.ConsoleLogger(socket.gethostname()).logger

        self.sudo = kwargs['sudo'] if 'sudo' in kwargs else True
        self.retrans = kwargs['retrans'] if 'retrans' in kwargs else 3
        self.timeout = kwargs['timeout'] if 'timeout' in kwargs else 600
        self.mount_options = kwargs.get('mount_options') or ''

        try:
            self.vip_range = [ip for ip in ip_utils.range_ipv4(kwargs['start_vip'], kwargs['end_vip'])]
        except (KeyError, AttributeError):
            self.vip_range = None

    def mount(self):
        mount_point = MOUNT_BASE + '/' + self.prefix + '_' + self.server
        try:
            os.makedirs('{}'.format(mount_point))
        except OSError as os_error:
            if os_error.errno == errno.EEXIST:
                pass
            elif os_error.errno == errno.EACCES:
                shell_utils.ShellUtils.run_shell_command('mkdir', '-p {}'.format(mount_point), sudo=self.sudo)
            else:
                self.logger.error(os_error)
                raise os_error
        try:
            shell_utils.ShellUtils.run_shell_command('umount', '-fl {}'.format(mount_point), sudo=self.sudo)
        except RuntimeError as e:
            self.logger.warn(e)
        if 'nfs' in self.mount_type:
            mtype = self.mount_type.strip('nfs')
            shell_utils.ShellUtils.run_shell_command('mount',
                                                     '-o {} {}:/{} {}'.format(self._nfs_options(mtype), self.server,
                                                                              self.export, mount_point),
                                                     sudo=self.sudo)
        elif 'smb' in self.mount_type:
            mtype = self.mount_type.strip('smb')
            share = self.export.lstrip('/')
            shell_utils.ShellUtils.run_shell_command(
                'mount', '-t cifs //{0}/{1} {2} -o {3}'.format(
                    self.server, share, mount_point, self._smb_options(mtype)),
                sudo=self.sudo)
        self.mount_points.append(mount_point)
        if not os.path.ismount(mount_point):
            self.logger.error('mount failed! type: {0} server: {1} export: {2} mount point: {3}'.
                              format(self.mount_type, self.server, self.export, mount_point))
            raise RuntimeError

    def _nfs_options(self, nfs_version):
        options = 'nfsvers={},timeo={},retrans={}'.format(nfs_version, self.timeout, self.retrans)
        if self.mount_options:
            options += ',' + self.mount_options
        return options

    # mount_type minus 'smb' -> vers= value the cifs module accepts (it takes '3' but not '2')
    SMB_VERS = {'1': '1.0', '2': '2.0', '21': '2.1', '3': '3'}

    def _smb_options(self, smb_version, smb_params=None):
        if smb_params is None:
            with open(os.path.expanduser(DYNAMO_PATH) + "/client/smb_params.json") as f:
                smb_params = json.load(f)
        parts = ['vers={}'.format(self.SMB_VERS.get(smb_version, smb_version)),
                 'username={}'.format(smb_params['user']),
                 'password={}'.format(smb_params['password'])]
        if smb_params.get('domain'):
            parts.append('domain={}'.format(smb_params['domain']))
        if 'uid=' not in self.mount_options:
            parts.append('uid={}'.format(os.getuid()))
        if 'gid=' not in self.mount_options:
            parts.append('gid={}'.format(os.getgid()))
        if self.mount_options:
            parts.append(self.mount_options)
        return ','.join(parts)

    def get_random_mountpoint(self):
        return random.choice(self.mount_points)

    def mount_all_vips(self):
        for vip in self.vip_range:
            mount_point = '/'.join([MOUNT_BASE, self.prefix + '_' + vip])
            try:
                os.makedirs('{}'.format(mount_point))
            except OSError as os_error:
                if os_error.errno == errno.EEXIST:
                    pass
                elif os_error.errno == errno.EACCES:
                    shell_utils.ShellUtils.run_shell_command('mkdir', '-p {}'.format(mount_point), sudo=self.sudo)
                else:
                    self.logger.error(os_error)
                    raise os_error
            try:
                if self.do_umount:
                    shell_utils.ShellUtils.run_shell_command('umount', '-fl {}'.format(mount_point), sudo=self.sudo)
            except RuntimeError as e:
                self.logger.warn(e)
            if 'nfs' in self.mount_type:
                mtype = self.mount_type.strip('nfs')
                export = "" if self.export == '/' else self.export
                try:
                    if not os.path.ismount(mount_point):
                        self.retry_method(shell_utils.ShellUtils.run_shell_command, 'mount',
                                          '-o {} {}:/{} {}'.format(self._nfs_options(mtype), vip, export,
                                                                   mount_point),
                                          sudo=True)
                except RuntimeError as e:
                    self.logger.error("Mount error {} {}".format(socket.gethostname(), e))

            elif 'smb' in self.mount_type:
                mtype = self.mount_type.strip('smb')
                share = self.export.lstrip('/')
                try:
                    if not os.path.ismount(mount_point):
                        self.retry_method(shell_utils.ShellUtils.run_shell_command, 'mount',
                                          '-t cifs //{0}/{1} {2} -o {3}'.format(
                                              vip, share, mount_point, self._smb_options(mtype)),
                                          sudo=self.sudo)
                except RuntimeError as e:
                    self.logger.error("Mount error {} {}".format(socket.gethostname(), e))
            self.mount_points.append(mount_point)
            if not os.path.ismount(mount_point):
                self.logger.error('mount failed! type: {} server: {} export: {} mount point: {}'.
                                  format(self.mount_type, self.server, self.export, mount_point))
                raise RuntimeError

    def retry_method(self, callback, command, params, sudo=False):
        for retry in range(self.num_of_retries):
            try:
                callback(command, params, sudo=sudo)
            except RuntimeError as e:
                if retry < self.num_of_retries:
                    self.logger.warn("Command failed, waiting 5 sec before retry ...")
                    time.sleep(5)
                else:
                    self.logger.error("Number of retries exceeded {} due to {}. "
                                      "{} failed".format(self.num_of_retries, e, callback.__name__))
            else:
                break
