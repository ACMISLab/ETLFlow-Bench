"""Joint construction and optimization SFT for Qwen3.5-4B and Qwen3.5-9B."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys

DATA = Path(__file__).resolve().parents[2] / 'data/sft'
HASHES = {
    'train': '11423fc57c0a8569c27ed0786fc30a83c28ee62e82f30f034d4af39d726d26dd',
    'validation': '95242ce704d7260d39a2354174a3e0a298b8cd17a97b7713b74d77313240b87c',
}


def samples():
    # One-based positions in the original joint export, bound to the hashes above.
    positions = {1: 'construction', 19337: 'optimization', 19509: 'longest', 9308: 'longest_answer'}
    rows = {}
    for split, expected in HASHES.items():
        digest = hashlib.sha256()
        with (DATA / f'{split}.jsonl').open('rb') as stream:
            for index, line in enumerate(stream, 1):
                digest.update(line)
                if split == 'train' and index in positions:
                    rows[positions[index]] = json.loads(line)
        if digest.hexdigest() != expected:
            raise ValueError(f'{split}.jsonl differs from the joint SFT export')
    return rows


def check_masks(model, rows):
    from swift.model import get_model_processor
    from swift.template import get_template

    _, processor = get_model_processor(str(model), load_model=False, model_type='qwen3_5', use_hf=True)
    template = get_template(processor, template_type='qwen3_5', max_length=65536,
                            truncation_strategy='raise', loss_scale='last_round+ignore_empty_think',
                            enable_thinking=False, preserve_thinking=False, add_non_thinking_prefix=True)
    template.set_mode('train')
    for name, row in rows.items():
        answer = row['messages'][-1]['content']
        encoded = template.encode(row)
        ids, labels = encoded['input_ids'], encoded['labels']
        supervised = [label for label in labels if label != -100]
        if (len(ids) > 65536 or len(supervised) > 32768
                or processor.tokenizer.decode(supervised) != answer + '<|im_end|>\n'
                or any(y != -100 and x != y for x, y in zip(ids, labels, strict=True))):
            raise ValueError(f'Invalid supervision mask for {name}')
        print(name, len(ids), len(supervised), flush=True)


def command(model, dataset, output, smoke=False):
    config = json.loads((model / 'config.json').read_text(encoding='utf-8'))
    width = config['text_config']['hidden_size']
    if config['model_type'] != 'qwen3_5' or width not in (2560, 4096):
        raise ValueError('Expected Qwen3.5-4B or Qwen3.5-9B')
    deepspeed = str(Path(__file__).resolve().with_name('zero3_cpu_optimizer.json')) if width == 2560 else 'zero3'
    options = {
        'model': str(model), 'model_type': 'qwen3_5', 'use_hf': True, 'tuner_type': 'full',
        'freeze_vit': True, 'freeze_aligner': True, 'freeze_llm': False,
        'torch_dtype': 'bfloat16', 'bf16': True, 'attn_impl': 'sdpa', 'deepspeed': deepspeed,
        'dataset': str(dataset), 'split_dataset_ratio': 0, 'strict': True,
        'max_length': 65536, 'truncation_strategy': 'delete',
        'loss_scale': 'last_round+ignore_empty_think', 'enable_thinking': False,
        'preserve_thinking': False, 'add_non_thinking_prefix': True,
        'use_logits_to_keep': True, 'use_liger_kernel': True,
        'padding_free': False, 'packing': False, 'per_device_train_batch_size': 1,
        'gradient_accumulation_steps': 8, 'gradient_checkpointing': True,
        'learning_rate': 2e-5, 'weight_decay': 0.01, 'max_grad_norm': 1,
        'lr_scheduler_type': 'cosine', 'warmup_ratio': 0.03,
        'average_tokens_across_devices': True, 'num_train_epochs': 3,
        'save_strategy': 'steps', 'eval_strategy': 'no',
        'logging_steps': 1, 'logging_nan_inf_filter': False, 'report_to': 'none',
        'seed': 42, 'data_seed': 42, 'output_dir': str(output), 'add_version': False,
        'dataset_num_proc': 4 if smoke else 16, 'dataloader_num_workers': 0,
        'save_only_model': False,
    }
    if width == 2560:
        options['optim'] = 'adamw_torch'
    if smoke:
        options.update(max_steps=2, save_steps=2, warmup_ratio=0.)
    else:
        options['save_steps'] = 1 / 12
    argv = [str(Path(sys.executable).with_name('swift')), 'sft']
    for key, value in options.items():
        argv.extend(['--' + key, str(value).lower() if isinstance(value, bool) else str(value)])
    return argv


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--model', type=Path, required=True)
    parser.add_argument('--output', type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--check', action='store_true', help='Check data and assistant masks on CPU only')
    mode.add_argument('--smoke', action='store_true', help='Run two optimizer steps on the longest examples')
    args = parser.parse_args()
    model = args.model.resolve()
    os.environ.update(HF_HUB_OFFLINE='1', TOKENIZERS_PARALLELISM='false', OMP_NUM_THREADS='1')
    if args.check:
        os.environ['CUDA_VISIBLE_DEVICES'] = ''
        check_masks(model, samples())
        return
    if args.output is None:
        parser.error('--output is required for training')
    output = args.output.resolve()
    if output.exists():
        parser.error('Choose a new output directory')
    devices = os.environ.get('CUDA_VISIBLE_DEVICES', '0,1,2,3').split(',')
    if len(set(devices)) != 4 or len(devices) != 4 or not all(d.isdigit() for d in devices):
        parser.error('Select four distinct GPU indices with CUDA_VISIBLE_DEVICES')
    dataset = output / 'smoke.jsonl' if args.smoke else DATA / 'train.jsonl'
    argv = command(model, dataset, output, args.smoke)
    rows = samples()
    used = subprocess.check_output(['nvidia-smi', '--id=' + ','.join(devices),
                                    '--query-gpu=memory.used', '--format=csv,noheader,nounits'], text=True)
    if len(used.splitlines()) != 4 or any(int(v) >= 1024 for v in used.splitlines()):
        raise RuntimeError('Training GPUs are occupied')
    output.mkdir(parents=True)
    if args.smoke:
        with dataset.open('w', encoding='utf-8') as stream:
            for key in ('longest', 'longest_answer'):
                stream.write((json.dumps(rows[key], ensure_ascii=False) + '\n') * 32)
    env = dict(os.environ, CUDA_VISIBLE_DEVICES=','.join(devices), NPROC_PER_NODE='4',
               PYTHONNOUSERSITE='1', PYTORCH_ALLOC_CONF='expandable_segments:True')
    env.setdefault('MASTER_PORT', '29641')
    cuda = Path(sys.prefix) / 'lib/python3.12/site-packages/nvidia/cu13'
    if cuda.is_dir():
        env.setdefault('CUDA_HOME', str(cuda))
    if env.get('CUDA_HOME'):
        env['PATH'] = str(Path(env['CUDA_HOME']) / 'bin') + os.pathsep + env['PATH']
    (output / 'launch.json').write_text(json.dumps({'argv': argv, 'gpu_ids': devices,
                                                    'data_sha256': HASHES['train']}, indent=2), encoding='utf-8')
    subprocess.run(argv, env=env, check=True)
    if args.smoke:
        logs = (output / 'logging.jsonl').read_text(encoding='utf-8').splitlines()
        losses = [r for r in map(json.loads, logs) if 'loss' in r]
        state = json.loads((output / 'checkpoint-2/trainer_state.json').read_text(encoding='utf-8'))
        if (len(losses) != 2 or state['global_step'] != 2
                or not all(math.isfinite(r[k]) for r in losses for k in ('loss', 'grad_norm'))):
            raise RuntimeError('Two-step training check failed')


if __name__ == '__main__':
    main()
