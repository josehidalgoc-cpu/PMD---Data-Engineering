"""Audit only repository sources; standard library, no network or inferred publication dates."""
from __future__ import annotations

import csv
import hashlib
import json
import math
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def inventory(root=ROOT):
    raw = root / 'data/almacen/raw'
    files, digest = [], hashlib.sha256()
    for path in sorted(raw.rglob('*'), key=lambda p: p.relative_to(raw).as_posix()):
        if not path.is_file():
            continue
        payload = path.read_bytes()
        sha = hashlib.sha256(payload).hexdigest()
        name = path.relative_to(raw).as_posix()
        digest.update(f'{name}\0{sha}\n'.encode())
        record = {'path': name, 'bytes': len(payload), 'sha256': sha,
                  'lfs_pointer': payload.startswith(b'version https://git-lfs.github.com/spec/v1')}
        if record['lfs_pointer']:
            raise ValueError(f'Unresolved Git LFS pointer: {name}')
        if path.suffix == '.csv':
            rows = list(csv.DictReader(payload.decode('utf-8-sig').splitlines()))
            columns = list(rows[0]) if rows else []
            record.update(rows=len(rows), columns=columns,
                          null_counts={k: sum(r[k] in ('', None) for r in rows) for k in columns})
            if 'provincia_id' in columns:
                record['provinces'] = sorted({r['provincia_id'] for r in rows})
            if 'fecha' in columns:
                dates = [r['fecha'] for r in rows if r['fecha']]
                record['date_range'] = [min(dates), max(dates)] if dates else []
            if {'anio', 'semana_epidemiologica'} <= set(columns):
                weeks = sorted({(int(r['anio']), int(r['semana_epidemiologica'])) for r in rows if r['anio'] and r['semana_epidemiologica']})
                record['epi_range'] = [list(weeks[0]), list(weeks[-1])] if weeks else []
                record['weeks'] = len(weeks)
            key = [k for k in ('enfermedad', 'provincia_id', 'fecha', 'anio', 'semana_epidemiologica') if k in columns]
            if key and 'tablas_extraidas' not in name:
                record['duplicate_keys'] = len(rows) - len({tuple(r[k] for k in key) for r in rows})
            for column, lower, upper in [('temperatura_media_c', -90, 65), ('humedad_media_pct', 0, 100),
                                          ('agua_estancada_pct', 0, 100), ('lluvia_mm', 0, float('inf')),
                                          ('densidad_poblacional', 0, float('inf')),
                                          ('casos', 0, float('inf')), ('acumulado_casos', 0, float('inf'))]:
                if column not in columns:
                    continue
                vals = [float(r[column]) for r in rows if r[column] not in ('', None)]
                record.setdefault('numeric', {})[column] = {
                    'observed': len(vals), 'min': min(vals) if vals else None, 'max': max(vals) if vals else None,
                    'invalid': sum(not math.isfinite(v) or not lower <= v <= upper for v in vals)}
                if column in ('casos', 'acumulado_casos'):
                    record['numeric'][column]['non_integer'] = sum(math.isfinite(v) and not v.is_integer() for v in vals)
            units = {'casos':'casos nuevos/semana', 'acumulado_casos':'casos acumulados, no usar como casos nuevos',
                     'temperatura_media_c':'grados Celsius', 'humedad_media_pct':'humedad relativa, %',
                     'lluvia_mm':'mm/dia', 'agua_estancada_pct':'% area observada elegible (no area provincial total)',
                     'densidad_poblacional':'habitantes/km2', 'poblacion':'habitantes', 'area_km2':'km2'}
            record['declared_units'] = {k:v for k,v in units.items() if k in columns}
            if 'cobertura_valida_pct' in columns:
                valid = [r for r in rows if r.get('agua_estancada_pct')]
                record['water_observed_below_60pct_coverage'] = sum(float(r['cobertura_valida_pct']) < 60 for r in valid)
                record['water_observed_provinces'] = sorted({r['provincia_id'] for r in valid})
                record['water_observed_by_year'] = dict(Counter(r['anio'] for r in valid))
                record['denominators'] = sorted({r['denominador'] for r in rows})
            record['availability_columns'] = [c for c in columns if 'disponible' in c or 'publicacion' in c]
        files.append(record)
    return {'source_commit': 'a08ba63240569820422616c768e1f84b8f832984',
            'dataset_sha256': digest.hexdigest(), 'files': files,
            'availability': 'Publication timestamps not verified; null remains unknown. Retrospective evaluation only.'}


if __name__ == '__main__':
    report = inventory()
    target = ROOT / 'docs/evidencias/fuentes-repositorio.json'
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    for item in report['files']:
        if item['path'].startswith(('openmeteo/', 'sentinel1/', 'poblacion/')):
            print(json.dumps(item, ensure_ascii=False))
    print('DATASET_SHA256=' + report['dataset_sha256'])
