from pathlib import Path

p = Path('scripts/bootstrap.sh')
text = p.read_text(encoding='utf-8')
marker = 'cd "$(dirname "$0")/.."\n'
addition = '\nif [[ "${1:-}" == "--ci" ]]; then\n  exec bash scripts/smoke.sh --bootstrap-only\nfi\n'
if '--bootstrap-only' not in text:
    if text.count(marker) != 1:
        raise SystemExit('Bootstrap marker differs')
    p.write_text(text.replace(marker, marker + addition), encoding='utf-8')

p = Path('.github/workflows/ci.yml')
text = p.read_text()
if 'Isolated Airflow smoke' not in text:
    text += '''
      - name: Isolated Airflow smoke
        env:
          NYCTAXI_AIRFLOW_IMAGE: nyctaxi-ci
        run: bash scripts/smoke.sh

      - name: Stop smoke environment
        if: always()
        run: docker compose -p nyctaxi_smoke -f compose.smoke.yaml stop
'''
    p.write_text(text)
print('SMOKE_FILES=READY')
