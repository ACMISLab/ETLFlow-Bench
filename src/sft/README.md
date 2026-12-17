# Jointly fine-tune Qwen3.5 on ETLFLowBench

English · [简体中文](README_zh.md)

This tutorial uses Qwen3.5-4B to train a single model to build workflows from source tables and target requirements and to optimize existing workflows while preserving their outputs. The same steps work for Qwen3.5-9B.

Open a Linux terminal in the `ETLFlow-Bench` root directory. Run all commands in the same Bash session so that the variables you set remain available.

## 1. Set up the training environment

You need Python 3.12, the CUDA toolkit, and four NVIDIA GPUs that support BF16. The smallest configuration tested used four NVIDIA RTX A6000 GPUs with 48 GB of memory each.

Create a virtual environment so that `python` and `swift` use the same dependencies.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install torch==2.13.0
python -m pip install ms-swift==4.6.0 transformers==5.19.0 deepspeed==0.19.9 \
  accelerate==1.15.0 peft==0.20.0 trl==0.29.1 liger-kernel==0.8.5 flash-linear-attention==0.6.0
python -m src.sft.train --help
```

Choose a CUDA build of PyTorch compatible with your NVIDIA driver. The final command should list `--model`, `--output`, `--check`, and `--smoke`.

## 2. Prepare the model and data

Unpack the two datasets once with `xz`. Allow 4.7 GB of free disk space. The command keeps the original archives.

```bash
xz -dk data/sft/train.jsonl.xz data/sft/validation.jsonl.xz
```

The script loads the model offline. Download the model weights, configuration, and tokenizer before you start. Set `model` to your local model directory. To train the 9B model, replace `4B` with `9B` in the path below.

```bash
model="$HOME/models/Qwen3.5-4B"
run="runs/$(basename "$model")-$(date +%Y%m%d-%H%M%S)"
ls "$model/config.json" "$model/tokenizer_config.json"
ls -lh data/sft/train.jsonl data/sft/validation.jsonl
```

The script reads both files and verifies their SHA-256 hashes. The training file already combines both tasks. The validation file is available for separate evaluation. The script does not compute validation metrics during training.

| File | Construction | Optimization | Total |
|---|---:|---:|---:|
| `data/sft/train.jsonl` | 19,336 | 3,319 | 22,655 |
| `data/sft/validation.jsonl` | 2,306 | 419 | 2,725 |

## 3. Check the training samples on CPU

```bash
python -m src.sft.train --model "$model" --check
```

A successful check prints four rows labeled `construction`, `optimization`, `longest`, and `longest_answer`. The first number on each row is the total token count. The second is the number of tokens used to compute the loss. The script checks that the loss covers only the complete assistant answer and its end marker.

If a checksum fails, download the affected JSONL file again. Reordering records, reserializing JSON, or converting line endings changes the hash.

## 4. Test GPU memory with two training steps

```bash
nvidia-smi --query-gpu=index,name,memory.used,memory.total --format=csv
export CUDA_VISIBLE_DEVICES=0,1,2,3
python -m src.sft.train --model "$model" --smoke --output "$run/smoke"
```

Use the `nvidia-smi` output to select four distinct GPU indices. Each GPU must have **less than 1,024 MiB in use** when training starts.

The smoke test runs two optimizer steps using the samples with the longest sequence and the longest answer. It checks the loss, gradient norms, and step count in `checkpoint-2`. Wait for the command to finish successfully before starting the full run.

## 5. Start joint training

```bash
python -m src.sft.train --model "$model" --output "$run/joint"
```

Training starts from the base model in `$model` and uses all 22,655 training samples. The script selects the ZeRO-3 configuration automatically. It offloads optimizer states to the CPU for 4B and uses standard ZeRO-3 for 9B.

The script fine-tunes all language model parameters in BF16 and freezes the vision encoder and alignment layers. It trains for 3 epochs with a learning rate of `2e-5` and a maximum sequence length of 65,536 tokens. With one sample per GPU, four GPUs, and eight gradient accumulation steps, the global batch size is 32.

## 6. Locate the fine-tuned model

Monitor progress in `$run/joint/logging.jsonl`. After training finishes, find the checkpoint with the highest step number.

```bash
checkpoint=$(ls -d "$run"/joint/checkpoint-* | sort -V | tail -n 1)
echo "$checkpoint"
ls "$checkpoint/config.json" "$checkpoint"/*.safetensors
```

Use the directory in `$checkpoint` as the model path when loading the fine-tuned model. Allow enough disk space for a full checkpoint every quarter epoch. To train again, repeat step 2 to generate a new output path. The script refuses to overwrite an existing output directory.
