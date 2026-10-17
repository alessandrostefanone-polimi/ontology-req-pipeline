@'
import json
from pathlib import Path

source = Path("artifacts/runs/fsae-rules/pipeline/document_requirements.jsonl")
target = Path("artifacts/runs/fsae-rules/pipeline/requirements_retry_failed.jsonl")
rows = [json.loads(line) for line in source.open(encoding="utf-8") if line.strip()]
rows = [row for row in rows if row.get("idx") in {303, 1269, 1447, 1480, 2247}]
target.write_text(
    "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows),
    encoding="utf-8",
)
print(f"Prepared {len(rows)} rows, starting at index {rows[0]['idx']}")
'@ | .venv\Scripts\python.exe -

.venv\Scripts\python.exe -m ontology_req_pipeline.cli run-evaluation-pipeline `
  --input-path artifacts/runs/fsae-rules/pipeline/requirements_retry_failed.jsonl `
  --output-dir artifacts/runs/fsae-rules/pipeline/evaluation_retry_failed `
  --provider openai --model gpt-6-luna `
  --normalization-provider openai --normalization-model gpt-6-luna `
  --grounding-provider openai --grounding-model gpt-6-luna `
  --reasoner Pellet `
  --extraction-method pipeline --normalization-method pipeline --grounding-method pipeline `
  --grounding-context-mode compact
