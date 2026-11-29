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
