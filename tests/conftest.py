import sys
from pathlib import Path

MOD_LIB = Path(__file__).resolve().parents[1] / 'lib'
if str(MOD_LIB) not in sys.path:
    sys.path.insert(0, str(MOD_LIB))
for _p in Path(__file__).resolve().parents:
    if (_p / '.datacore' / 'lib').is_dir():
        _cl = str(_p / '.datacore' / 'lib')
        if _cl not in sys.path:
            sys.path.append(_cl)
        break
