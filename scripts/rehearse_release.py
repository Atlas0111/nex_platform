"""Offline rehearsal of an actual tracked-source export and imported Git snapshot."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import zipfile

from export_release import git,source_files,export,verify_bundle
from verify_distribution import verify_import,require

def run(repository):
    commit=git("rev-parse","HEAD").decode().strip()
    files=source_files(commit)
    with tempfile.TemporaryDirectory() as temp:
        root=Path(temp)
        a,b=root/"candidate-a.zip",root/"candidate-b.zip"
        manifest=export(files,commit,repository,a)
        export(files,commit,repository,b)
        require(a.read_bytes()==b.read_bytes(),"candidate ZIP not reproducible")
        require(verify_bundle(a,validate_code=True)==manifest,"bundle manifest mismatch")
        imported=root/"imported"
        imported.mkdir()
        # The complete allowlist and checksums were validated above. No code
        # from an externally supplied archive is executed.
        with zipfile.ZipFile(a) as archive:
            archive.extractall(imported)
        subprocess.run(["git","init","-q",str(imported)],check=True)
        subprocess.run(["git","-C",str(imported),"-c","core.autocrlf=false","add","-f","--","."],check=True)
        result=verify_import(imported,tracked=True)
        require(result["files"]==len(files) and result["source_commit"]==commit,"import identity")
        return {"status":"passed","version":manifest["target_version"],"source_commit":commit,
                "destination":manifest["public_repository"],"files":result["files"],
                "manifest_sha256":result["manifest_sha256"],
                "candidate_sha256":hashlib.sha256(a.read_bytes()).hexdigest(),
                "candidate_bytes":a.stat().st_size,"reproducible_zip":True,
                "scope":"Local export/import rehearsal only; not a public repository import, tag or deployment."}

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--repository",required=True)
    a=p.parse_args()
    print(json.dumps(run(a.repository),sort_keys=True))

if __name__=="__main__":
    main()
