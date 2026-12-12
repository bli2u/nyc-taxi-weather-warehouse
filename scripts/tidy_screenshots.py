"""Crop only screenshot borders; preserve screenshot pixels and text."""
from pathlib import Path
import re
import shutil
import tempfile
from io import BytesIO
from PIL import Image

root = Path(__file__).resolve().parents[1]
evidence = root / 'docs/evidence'
# Original dimensions, top boundary, bottom boundary (exclusive).
crops = {
    'dashboard-jfk-wet.webp': ((1917, 1078), 110, 1020),
    'dashboard-jfk-dry.webp': ((1917, 1078), 110, 1020),
    'dashboard-hourly-rain.webp': ((1917, 1077), 110, 1020),
}
prepared = {}
for name, (original_size, top, bottom) in crops.items():
    path = evidence / name
    with Image.open(path) as im:
        if im.size == (original_size[0], bottom-top):
            print(f'Already cropped: {name}')
            continue
        if im.size != original_size:
            raise SystemExit(f'Unexpected dimensions: {name}: {im.size}; no files changed')
        result = im.crop((0, top, im.width, bottom))
        buffer = BytesIO()
        result.save(buffer, format='WEBP', lossless=True)
        prepared[path] = buffer.getvalue()

readme = root / 'README.md'
text = readme.read_text(encoding='utf-8-sig')
text = re.sub(r'^!\[[^\n]*\]\(docs/evidence/github-actions\.webp\)\s*\n', '', text, flags=re.M)
text = re.sub(r'^الصورة توثق نجاح التشغيل على النسخة `0c4fe4c`[^\n]*\n', '', text, flags=re.M)
backup = Path(tempfile.mkdtemp(prefix='nyctaxi-screenshot-backup-'))
for path, content in prepared.items():
    shutil.copy2(path, backup / path.name)
    path.write_bytes(content)
shutil.copy2(readme, backup / 'README.md')
readme.write_text(text, encoding='utf-8')
print(f'Backup: {backup}')
print('SCREENSHOT_CROP=PASS')
print('Overview unchanged: it already contains the dashboard without browser or taskbar.')
