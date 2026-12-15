"""Extract two authorization slices. No checkout modification. Uses a deterministic clock."""
from pathlib import Path
import hashlib, sys, tempfile, subprocess
here = Path(__file__).resolve().parent
if len(sys.argv)>1:
    raw=Path(sys.argv[1]).read_bytes()
    print('desktop source SHA-256',hashlib.sha256(raw).hexdigest())
    src=raw.decode()
    i=src.index('    pub fn permits(&self, principal: &str, control: bool)')
    permits=src[i:src.index('\n}',i)]
    i=src.index('            let ctx = self.context',src.index('        pub fn open(\n'))
    opening=src[i:src.index('            let slot = ctx',i)]
    text=(here/'fixture.in').read_text().replace('@permits',permits).replace('@open',opening)
    if text != (here/'extracted.rs').read_text():
        raise ValueError('Desktop decision blocks changed. Review the fixture and Lean model.')
    print('Both desktop authorization blocks match the checked fixture exactly')
with tempfile.TemporaryDirectory() as tmp:
    exe=Path(tmp)/'gate'
    subprocess.run(['rustc','--edition=2024','-Dwarnings',str(here/'extracted.rs'),'-o',exe],check=True)
    bits=subprocess.check_output([exe],text=True).strip()
    assert len(bits)==576 and set(bits)=={'0','1'}
    print('cases',len(bits),'allowed',bits.count('1'),'denied',bits.count('0'))
    (here/'Observed.lean').write_text('-- Generated from the Rust decision slices.\ndef observed : String := "'+bits+'"\n')
