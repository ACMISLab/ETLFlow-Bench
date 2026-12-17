# 用 ETLFLowBench 联合微调 Qwen3.5

[English](README.md) · 简体中文

本教程以 Qwen3.5-4B 为例，使用同一份训练集让模型学习如何根据源表和目标要求构建工作流，以及如何在保持输出一致的前提下优化已有工作流。也可以选择 Qwen3.5-9B，训练步骤相同。

请在 Linux 上打开终端，进入 `ETLFlow-Bench` 根目录。以下命令在同一个 Bash 会话中依次执行。

## 1. 创建训练环境

准备 Python 3.12、CUDA 工具链和 4 张支持 BF16 的 NVIDIA GPU。已测试的最低配置为 4 张 NVIDIA RTX A6000，每张配备 48 GB 显存。

创建独立环境，让 `python` 和 `swift` 使用同一套依赖。

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install torch==2.13.0
python -m pip install ms-swift==4.6.0 transformers==5.19.0 deepspeed==0.19.9 \
  accelerate==1.15.0 peft==0.20.0 trl==0.29.1 liger-kernel==0.8.5 flash-linear-attention==0.6.0
python -m src.sft.train --help
```

请选用与本机驱动兼容的 PyTorch CUDA 构建。最后一条命令应列出 `--model`、`--output`、`--check` 和 `--smoke`。

## 2. 准备模型和数据

首次使用时用 `xz` 解压训练集和验证集。请预留 4.7 GB 磁盘空间，以下命令会保留原压缩包。

```bash
xz -dk data/sft/train.jsonl.xz data/sft/validation.jsonl.xz
```

脚本以离线模式加载模型。请先将完整的模型权重、配置和分词器放在本地。根据实际位置修改 `model`。如果使用 9B，将下面的 `4B` 改为 `9B` 即可。

```bash
model="$HOME/models/Qwen3.5-4B"
run="runs/$(basename "$model")-$(date +%Y%m%d-%H%M%S)"
ls "$model/config.json" "$model/tokenizer_config.json"
ls -lh data/sft/train.jsonl data/sft/validation.jsonl
```

脚本自动读取并校验以下两个文件。训练集已经合并两类样本，可直接使用。验证集留作独立评测，训练期间不会自动计算验证指标。

| 文件 | 构建 | 优化 | 合计 |
|---|---:|---:|---:|
| `data/sft/train.jsonl` | 19,336 | 3,319 | 22,655 |
| `data/sft/validation.jsonl` | 2,306 | 419 | 2,725 |

## 3. 在 CPU 上检查训练样本

```bash
python -m src.sft.train --model "$model" --check
```

检查通过后，终端会分别打印 `construction`、`optimization`、`longest` 和 `longest_answer`。每行的两个数字依次表示总 token 数和参与损失计算的 token 数。脚本会确认只对完整的 assistant 答案及结束符计算损失。

如果提示文件校验失败，请重新下载对应的 JSONL 文件。重新排序、重新序列化或转换换行符都会改变文件哈希。

## 4. 用两步训练检查 GPU 和显存

```bash
nvidia-smi --query-gpu=index,name,memory.used,memory.total --format=csv
export CUDA_VISIBLE_DEVICES=0,1,2,3
python -m src.sft.train --model "$model" --smoke --output "$run/smoke"
```

请根据查询结果选择 4 个不同的 GPU 编号。启动时每张卡的已用显存须低于 1,024 MiB。

试跑使用最长序列和最长答案样本，执行两个优化步。脚本会检查损失、梯度范数和 `checkpoint-2` 的步数。命令成功退出后再开始正式训练。

## 5. 启动联合训练

```bash
python -m src.sft.train --model "$model" --output "$run/joint"
```

正式训练从 `$model` 指定的基础模型开始，使用全部 22,655 条训练样本。脚本根据模型配置自动选择 ZeRO-3 策略。4B 将优化器状态卸载到 CPU，9B 使用标准 ZeRO-3。

训练采用 BF16，微调语言模型的全部参数，冻结视觉编码器和对齐层。默认训练 3 轮，学习率为 `2e-5`，最大序列长度为 65,536。每卡批量为 1，使用 4 张卡并累积 8 步梯度，全局批量为 32。

## 6. 找到训练好的模型

训练期间可查看 `$run/joint/logging.jsonl` 了解进度。训练完成后，按步数找到最后一个检查点。

```bash
checkpoint=$(ls -d "$run"/joint/checkpoint-* | sort -V | tail -n 1)
echo "$checkpoint"
ls "$checkpoint/config.json" "$checkpoint"/*.safetensors
```

后续加载微调模型时，将 `$checkpoint` 指向的目录作为模型路径。脚本每四分之一轮保存一次完整检查点，请预留足够的磁盘空间。再次训练时，请重新执行第 2 步生成新的输出路径，脚本会拒绝覆盖已有目录。
