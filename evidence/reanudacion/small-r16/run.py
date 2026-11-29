from contextlib import contextmanager
from pathlib import Path
import json
import os
import time
import torch

from polymarket_mvp.download import atomic_json
from polymarket_mvp.full import evaluate_split
from polymarket_mvp.model import train, verify_adapter

out = Path(__file__).resolve().parent
root = out.parent
baseline = json.loads((root / 'full_result.json').read_text())

class Progress:
    deadline = None
    @contextmanager
    def stage(self, name):
        atomic_json(out / 'status.json', dict(stage=name, pid=os.getpid(), started=time.time()))
        print(name, flush=True)
        yield

progress = Progress()
try:
    if not torch.cuda.is_available() or not torch.cuda.is_bf16_supported():
        raise RuntimeError('Se necesita CUDA con BF16.')
    with progress.stage('training'):
        folder = out / 'full_model'
        model, report = train(root / 'full_packs/train', folder, microbatch=256,
                              resume=(folder / 'checkpoint.json').exists())
        assert report['complete']
        assert report['trained_windows'] == baseline['training']['trained_windows']
        verified = verify_adapter(folder)
    comparison = {}
    calibration = None
    for split in ('validation', 'test'):
        metrics = evaluate_split(out, split, model, progress, 32 * 1024**3, calibration=calibration)
        old = baseline[split]
        assert metrics['windows'] == old['windows']
        for metric in ('mae', 'rmse'):
            assert abs(metrics['persistence_' + metric] - old['persistence_' + metric]) < 1e-9
        comparison[split] = {
            label: {metric: source[prefix + '_' + metric] for metric in ('mae', 'rmse')}
            for label, source, prefix in (
                ('r16', metrics, 'lora'), ('r8', old, 'lora'), ('persistence', old, 'persistence')
            )
        }
        if split == 'validation':
            calibration = metrics['calibration']
    atomic_json(out / 'result.json', dict(complete=True, rank=16, alpha=32, training=report,
        training_r8={k:baseline['training'][k] for k in ('elapsed_seconds','trainable_parameters','trained_windows','windows_per_second')},
        adapter_verification=verified, comparison=comparison))
    atomic_json(out / 'status.json', dict(stage='complete', finished=time.time()))
except BaseException as error:
    atomic_json(out / 'status.json', dict(stage='failed', error=repr(error)))
    raise
