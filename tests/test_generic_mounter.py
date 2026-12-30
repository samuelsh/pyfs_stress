import logging
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'client'))

from client.generic_mounter import Mounter  # noqa: E402


def make_mounter(**kwargs):
    return Mounter('10.0.0.1', 'vol', 'nfs3', 'VFS_STRESS', logger=logging.getLogger('test'), **kwargs)


def test_nfs_options_without_extra():
    assert make_mounter()._nfs_options('3') == 'nfsvers=3,timeo=600,retrans=3'


def test_nfs_options_appends_extra():
    mounter = make_mounter(mount_options='lookupcache=none,actimeo=0')
    assert mounter._nfs_options('3') == 'nfsvers=3,timeo=600,retrans=3,lookupcache=none,actimeo=0'


def test_smb_options_with_and_without_domain_and_extra():
    uid, gid = os.getuid(), os.getgid()
    mounter = make_mounter(mount_options='actimeo=0,cache=none')
    opts = mounter._smb_options('3', {'user': 'u', 'password': 'p', 'domain': 'DOM'})
    assert opts == f'vers=3,username=u,password=p,domain=DOM,uid={uid},gid={gid},actimeo=0,cache=none'
    opts_nodom = make_mounter()._smb_options('3', {'user': 'u', 'password': 'p', 'domain': ''})
    assert opts_nodom == f'vers=3,username=u,password=p,uid={uid},gid={gid}'
    # the cifs module rejects a bare 'vers=2'; the stripped mount type is mapped to an accepted value
    assert make_mounter()._smb_options('2', {'user': 'u', 'password': 'p'}).startswith('vers=2.0,')
