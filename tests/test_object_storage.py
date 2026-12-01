"""Offline protocol tests; real S3 semantics are verified separately."""
import io
import tempfile
import unittest
from pathlib import Path
from nexus.object_storage import Store,Conflict,sha,fixture,validate_report


class Error(Exception):
    def __init__(self,code):
        self.response={"Error":{"Code":code}}


class MemoryS3:
    def __init__(self):
        self.objects={}
    def get_object(self,Bucket,Key):
        if Key not in self.objects:
            raise Error("NoSuchKey")
        data=self.objects[Key]
        return {"Body":io.BytesIO(data),"ContentLength":len(data),"ETag":'"'+sha(data)+'"'}
    def put_object(self,Bucket,Key,Body,IfNoneMatch=None,IfMatch=None,Metadata=None):
        old=self.objects.get(Key)
        if IfNoneMatch=="*" and old is not None:
            raise Error("PreconditionFailed")
        if IfMatch is not None and (old is None or IfMatch!='"'+sha(old)+'"'):
            raise Error("PreconditionFailed")
        self.objects[Key]=bytes(Body)


class ObjectStorageTests(unittest.TestCase):
    def test_immutable_retry(self):
        s=Store(MemoryS3(),"test","fixture")
        identity,created=s.immutable(b"data")
        self.assertTrue(created)
        self.assertEqual(s.immutable(b"data"),(identity,False))
        self.assertEqual(s.read(identity),b"data")

    def test_corrupt_object(self):
        c=MemoryS3()
        s=Store(c,"test","fixture")
        ident,_=s.immutable(b"data")
        c.objects[s.key("objects/"+ident)]=b"other"
        with self.assertRaisesRegex(ValueError,"remote checksum mismatch"):
            s.read(ident)

    def test_missing_pointer(self):
        s=Store(MemoryS3(),"test","fixture")
        self.assertEqual(s.current(),(None,None))

    def test_complete_protocol_fixture(self):
        with tempfile.TemporaryDirectory() as tmp:
            s=Store(MemoryS3(),"test","fixture")
            r=fixture(Path(tmp),s)
            self.assertEqual(r["stale_writer_conflicts"],1)
            self.assertEqual(r["checksum_rejections"],1)
            self.assertEqual(s.current()[0],r["new_manifest"])

    def test_invalid_report(self):
        with self.assertRaisesRegex(ValueError,"object storage identity"):
            validate_report({"schema_version":1,"status":"failed","mode":"historical_batch"})
