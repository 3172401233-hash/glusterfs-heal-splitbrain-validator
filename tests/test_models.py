import unittest

from gluster_heal_splitbrain_validator.models import (
    ACL_XATTR_NAME,
    AclEntry,
    FileBundle,
    XAttr,
    XAttrSet,
    decode_acl,
    encode_acl,
    parent_dir,
)


GFID = "00000000-0000-0000-0000-000000000001"


class AclTests(unittest.TestCase):
    def test_acl_round_trip_is_stable(self):
        entries = [
            AclEntry("other", "", 4),
            AclEntry("user", "bob", 6),
            AclEntry("user", "alice", 4),
            AclEntry("mask", "", 6),
            AclEntry("group", "dev", 4),
        ]
        blob = encode_acl(entries)
        decoded = decode_acl(blob)
        self.assertEqual(sorted(e.token() for e in decoded),
                         sorted(e.token() for e in entries))
        # Order-independent canonical encoding.
        self.assertEqual(blob, encode_acl(list(reversed(entries))))


class FileBundleTests(unittest.TestCase):
    def test_make_produces_whole_bundle_with_uniform_provenance(self):
        bundle = FileBundle.make(
            "/report.txt",
            payload=b"hello",
            brick_id="b1",
            commit_seq=1,
            clock_s=1.0,
            gfid=GFID,
            acl=[AclEntry("user", "alice", 6)],
            xattrs=XAttrSet((XAttr("user.note", b"n"),)),
        )
        self.assertEqual(len(bundle.bundle_id), 64)
        self.assertTrue(bundle.is_whole())
        self.assertEqual(bundle.provenance_ids(), frozenset({bundle.bundle_id}))
        self.assertEqual(bundle.metadata.size, 5)
        self.assertEqual(bundle.xattrs.get(ACL_XATTR_NAME),
                         encode_acl([AclEntry("user", "alice", 6)]))
        # Fingerprint is content-addressed: same content -> same id.
        twin = FileBundle.make(
            "/report.txt", payload=b"hello", brick_id="b1", commit_seq=1,
            clock_s=1.0, gfid=GFID,
            acl=[AclEntry("user", "alice", 6)],
            xattrs=XAttrSet((XAttr("user.note", b"n"),)),
        )
        self.assertEqual(twin.bundle_id, bundle.bundle_id)

    def test_distinct_component_changes_distinct_bundle_id(self):
        base = FileBundle.make("/f", payload=b"abc", brick_id="b", commit_seq=1,
                               clock_s=1.0, gfid=GFID)
        changed_data = FileBundle.make("/f", payload=b"abd", brick_id="b",
                                      commit_seq=1, clock_s=1.0, gfid=GFID)
        changed_acl = FileBundle.make(
            "/f", payload=b"abc", brick_id="b", commit_seq=1, clock_s=1.0,
            gfid=GFID, acl=[AclEntry("user", "bob", 7)],
        )
        self.assertNotEqual(base.bundle_id, changed_data.bundle_id)
        self.assertNotEqual(base.bundle_id, changed_acl.bundle_id)

    def test_assemble_mixed_has_split_provenance(self):
        data_side = FileBundle.make("/f", payload=b"NEW-DATA", brick_id="a",
                                   commit_seq=2, clock_s=12.0, gfid=GFID)
        meta_side = FileBundle.make(
            "/f", payload=b"old", brick_id="b", commit_seq=2, clock_s=13.0,
            gfid=GFID, acl=[AclEntry("user", "bob", 6)],
        )
        mixed = FileBundle.assemble_mixed(
            "/f",
            data_source=data_side,
            metadata_source=meta_side,
            xattr_source=meta_side,
            dir_entry_source=meta_side,
            brick_id="a",
            commit_seq=3,
            clock_s=14.0,
        )
        self.assertEqual(mixed.kind, "mixed")
        self.assertFalse(mixed.is_whole())
        self.assertGreaterEqual(len(mixed.provenance_ids()), 2)
        self.assertEqual(mixed.data.digest, data_side.data.digest)
        self.assertEqual(mixed.xattrs.get(ACL_XATTR_NAME),
                         meta_side.xattrs.get(ACL_XATTR_NAME))

    def test_parent_dir(self):
        self.assertEqual(parent_dir("/report.txt"), "/")
        self.assertEqual(parent_dir("/data/report.txt"), "/data")
        self.assertEqual(parent_dir("report.txt"), "/")


if __name__ == "__main__":
    unittest.main()
