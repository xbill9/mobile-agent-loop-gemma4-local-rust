#!/bin/bash
# Serve Gemma 4 with llama.cpp's OpenAI-compatible server on :8080.
#   ./serve.sh [e2b|e4b] [1650ti|irisxe]     (stops any running llama-server first)
# Hardware defaults to 1650ti when nvidia-smi is present, else irisxe.
#   1650ti: CUDA on a 4 GB GTX 1650 Ti with the QAT drafter; paths and draft lengths from the
#           gemma4-dev 1650 Ti rigs' tpu.env (as in multi-agent-loop-gemma4-local).
#   irisxe: Vulkan on an Intel Iris Xe iGPU (llama.cpp 7182ef7 build-vulkan), flash attention
#           off, which the gemma4-dev i5-1340P profile run measured as faster there. E2B only.
# Sampling defaults are Gemma 4's generation_config (temperature 1.0, top-k 64, top-p 0.95).
set -eu
M=${1:-e2b}
HW=${2:-$(command -v nvidia-smi >/dev/null && echo 1650ti || echo irisxe)}
SAMPLING=(--jinja --reasoning off --metrics --temp 1.0 --top-k 64 --top-p 0.95)
usage() { echo "usage: $0 e2b|e4b [1650ti|irisxe]"; exit 2; }
pkill -x llama-server 2>/dev/null && while pgrep -x llama-server >/dev/null; do sleep 1; done

case $HW in
  1650ti)
    case $M in
      e2b) ENV=$HOME/gemma4-dev/local-llamacpp-1650ti-2b-q4_0/tpu.env ;;
      e4b) ENV=$HOME/gemma4-dev/local-llamacpp-1650ti-4b-q4_0/tpu.env ;;
      *) usage ;;
    esac
    get() { grep "^$1=" "$ENV" | cut -d= -f2- | tr -d '"'; }
    exec "$(get LLAMA_SERVER_BIN)" -m "$(get MODEL_PATH)" --alias "gemma-4-$M" \
      --host 127.0.0.1 --port 8080 -ngl 99 -c "${CTX:-32768}" -fa 1 -t 6 -tb 12 --parallel 1 \
      "${SAMPLING[@]}" \
      -md "$(get SPEC_DRAFT_MODEL)" --spec-type draft-mtp -ngld all --spec-draft-n-max "$(get SPEC_DRAFT_N_MAX)"
    ;;
  irisxe)
    [ "$M" = e2b ] || { echo "irisxe: only e2b is set up"; exit 2; }
    BIN=${LLAMA_SERVER_BIN:-$HOME/llama.cpp-7182ef7/build-vulkan/bin/llama-server}
    MODEL=${MODEL_PATH:-$HOME/models/gemma-4-E2B-it-qat-q4_0-exact-v2/gemma-4-E2B-it-q4_0-exact.gguf}
    exec "$BIN" -m "$MODEL" --alias "gemma-4-$M" \
      --host 127.0.0.1 --port 8080 -ngl 99 -c "${CTX:-16384}" -fa 0 -t 8 --parallel 1 \
      "${SAMPLING[@]}"
    ;;
  *) usage ;;
esac
