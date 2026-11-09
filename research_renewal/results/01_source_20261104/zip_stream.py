"""Read ZIP members through 7-Zip when stdlib lacks the compression codec."""
from contextlib import contextmanager
from pathlib import Path
import hashlib,io,json,os,platform,shutil,subprocess,tarfile,zipfile,zlib
from urllib.request import urlopen

TOOL_URL='https://www.7-zip.org/a/7z2301-linux-x64.tar.xz'
TOOL_SHA='23babcab045b78016e443f862363e4ab63c77d75bc715c0b3463f6134cbcf318'


def decoder(out, explicit=''):
    path=explicit or next((shutil.which(n) for n in ['7zz','7z','7za'] if shutil.which(n)),None)
    if not path:
        if platform.system()!='Linux' or platform.machine() not in ['x86_64','amd64']:
            raise RuntimeError('Set sevenzip_path to a compatible 7-Zip executable')
        folder=Path(out).parent/'02e_decoder_2301';folder.mkdir(exist_ok=True)
        archive=folder/'7zip.tar.xz'
        if not archive.is_file() or hashlib.sha256(archive.read_bytes()).hexdigest()!=TOOL_SHA:
            with urlopen(TOOL_URL,timeout=90) as response:
                b=response.read(4_000_001)
            if len(b)>4_000_000 or hashlib.sha256(b).hexdigest()!=TOOL_SHA:
                raise ValueError('Portable decoder download hash/size mismatch')
            archive.write_bytes(b)
        path=str(folder/'7zz')
        # Copy only one explicitly named binary; no recursive archive extraction.
        with tarfile.open(archive,'r:xz') as t:
            info=t.getmember('7zz')
            if not info.isfile() or info.size>10_000_000:raise ValueError('Unexpected portable decoder member')
            with t.extractfile(info) as src:Path(path).write_bytes(src.read())
        os.chmod(path,0o700)
    path=str(Path(path).resolve())
    result=subprocess.run([path,'i'],capture_output=True,text=True,timeout=30)
    if result.returncode:raise RuntimeError('Cannot start 7-Zip decoder: '+result.stderr[-1000:])
    record={'executable':path,'sha256':hashlib.sha256(Path(path).read_bytes()).hexdigest(),'version_and_formats':result.stdout,'download_url_if_needed':TOOL_URL,'portable_archive_expected_sha256':TOOL_SHA}
    (Path(out)/'zip_decoder.json').write_text(json.dumps(record,indent=2),encoding='utf-8')
    return path


class IntegrityReader(io.RawIOBase):
    def __init__(self, source):super().__init__();self.source=source;self.count=0;self.crc=0
    def readable(self):return True
    def readinto(self, b):
        data=self.source.read(len(b));n=len(data);b[:n]=data
        self.count+=n;self.crc=zlib.crc32(data,self.crc);return n


@contextmanager
def open_member(archive, info, out, executable=None):
    if info.compress_type in [zipfile.ZIP_STORED,zipfile.ZIP_DEFLATED,zipfile.ZIP_BZIP2,zipfile.ZIP_LZMA]:
        with zipfile.ZipFile(archive) as z:
            with z.open(info) as stream:yield stream
        return
    if not executable:raise RuntimeError('Unsupported ZIP method requires decoder preflight')
    log=Path(out)/('decoder_'+hashlib.sha256(info.filename.encode()).hexdigest()[:12]+'.log')
    with log.open('wb') as stderr:
        process=subprocess.Popen([executable,'x','-so','-y',str(Path(archive).resolve()),info.filename],stdout=subprocess.PIPE,stderr=stderr)
        raw=IntegrityReader(process.stdout);stream=io.BufferedReader(raw,buffer_size=1024*1024)
        try:
            yield stream
            # Consume any remainder to verify archive member length and CRC even
            # if a caller reads only a portion. Full production scans read to EOF.
            while stream.read(1024*1024):pass
            rc=process.wait(timeout=60)
            if rc!=0:raise RuntimeError('7-Zip failed with exit '+str(rc)+'; see '+log.name)
            if raw.count!=info.file_size or raw.crc & 0xffffffff != info.CRC:
                raise ValueError('Decoded ZIP member size/CRC mismatch: '+info.filename)
        finally:
            stream.close();process.stdout.close()
            if process.poll() is None:
                process.terminate()
                try:process.wait(timeout=10)
                except subprocess.TimeoutExpired:process.kill();process.wait()
