# LLM backends

Two stages call an LLM. `as_detection` extracts sibling ASNs from PeeringDB `notes` and `aka`. `favicon_analysis` sends favicons to a vision model, which names the brand behind them. Both work with any server that speaks the OpenAI chat completions API.

!!! warning "`gpt-4o-mini` shuts down on 14 January 2027"
    It is the paper's model and the default. [OpenAI's deprecations page](https://developers.openai.com/api/docs/deprecations) recommends `gpt-6-luna` as the replacement, which has not been evaluated with Borges. Any other model gives mappings that differ from the paper's. A full run with Qwen3 8B agreed with `gpt-4o-mini` on 99.4% of sibling extractions ([evaluation](open-weight-evaluation.md)).

## Choose a backend

| Backend | Runs on | Cost | Command |
|---|---|---|---|
| OpenAI (default) | OpenAI's API | about US$3 per full run with `gpt-4o-mini` | `borges pipeline run` |
| [Ollama](#ollama) | your GPU, 12 GB or more | free | `borges --llm ollama pipeline run` |
| [vLLM](#vllm) | your GPU server, 24 GB or more | free | `borges --llm vllm-qwen3 pipeline run` |
| [Cloudflare Workers AI](#cloudflare-workers-ai-no-gpu) | Cloudflare | free up to a daily quota | `borges --llm workers-ai pipeline run` |

Other servers with this API, such as SGLang, llama.cpp's `llama-server` and LM Studio, have no shipped profile. Set `base_url` and `model` yourself. Hosted providers also need `api_key: ${YOUR_KEY_VARIABLE}`, and none except OpenAI and Workers AI has been tested.

## Use a profile

A profile is a YAML file with the keys of `api.llm`. `--llm` replaces `api.llm` with a profile for one command. It takes the name of a [shipped profile](https://github.com/NU-AquaLab/borges/tree/main/docs/llm-backends) or the path of your own file:

```bash
borges --llm ollama pipeline run
borges --llm my-server.yaml pipeline run
```

Before a full run, send a few real requests from a clone of the repository:

```bash
python scripts/check_llm_backend.py --llm ollama --vision
```

The check fails only if the backend does not work. If the model finds other siblings than expected, the check prints a warning.

To keep the settings in `config.yaml`, copy the whole profile into `api.llm`, not only `base_url` and `model`. The default `timeout` of 30 s, for example, suits the OpenAI API but not every server.

## Choose a model

Use `--model` for one command, or set `api.llm.model` in `config.yaml`:

```bash
borges --model NAME pipeline run
```

`favicon_analysis` uses the same model unless you set `api.llm.vision_model`. Set it only when the text model does not accept images, or skip that stage. Older `config.yaml` files may still contain `vision_model: gpt-4o-mini`. Delete that line or change it.

If the provider does not serve the model, or the model rejects a setting such as `temperature: 0`, Borges stops at the first request and names the problem.

## Settings

These keys go under `api.llm`:

| Setting | What it does |
|---|---|
| `base_url` | The server's address. Local servers ignore `api_key`, so you can leave it unset. |
| `structured_output` | Sends the JSON schema of `as_detection` as `response_format`, so the answer can always be parsed. Small models break free-form JSON. |
| `max_concurrency` | Requests in flight, in both LLM stages. `1` reproduces the paper's run. 16 to 64 keeps a vLLM GPU busy. |
| `temperature`, `seed` | Keep `temperature: 0` and set a seed for repeatable answers. |
| `extra_body` | Server-specific options, sent as they are. For example, it turns off thinking in Qwen3 or GLM. Borges also removes `<think>` blocks before parsing. |
| `cache_dir` | Stores every answer on disk, keyed by model name, settings and prompt. A rerun sends only the missing requests. Give each quantization its own model name. |
| `max_tokens` | Limits the answer length. |
| `max_tokens_field` | The request field that carries `max_tokens`. The default is `max_completion_tokens`. Ollama needs `max_tokens`. |
| `input_price_per_mtok`, `output_price_per_mtok` | US$ per million tokens, for the cost estimate in the log. Only `gpt-4o-mini` has a built-in price. |

The log counts answers that failed or could not be parsed ("N of M LLM answers failed"). Those ASNs get no siblings from the LLM. The old key `api.openai` still works as an alias of `api.llm`.

## Ollama

The `ollama` profile uses Qwen3-8B and Qwen3-VL, the models in the [evaluation](open-weight-evaluation.md).

```bash
ollama pull qwen3:8b
ollama pull qwen3-vl:8b-instruct
borges --llm ollama pipeline run
```

- **Parallel requests.** Set `OLLAMA_NUM_PARALLEL` on the server to the profile's `max_concurrency`, which is 4. Ollama queues any requests above that number. Each parallel slot needs its own context memory on the GPU.
- **Answer length.** Ollama ignores `max_completion_tokens`, so a limit needs `max_tokens_field: max_tokens`. The profile sets that field but no limit, because a limit can change `favicon_analysis` results.

## vLLM

[vLLM](https://docs.vllm.ai) batches concurrent requests and can constrain answers to a JSON schema. Each profile has its `vllm serve` command at the top:

| Profile | Model | Hardware |
|---|---|---|
| `vllm-qwen3` | Qwen3-8B | one GPU with 24 GB or more |
| `vllm-glm` | GLM-4.5-Air (106B MoE, 12B active) | 2 × 80 GB, or one in FP8 |
| `vllm-kimi` | Kimi K2 Instruct (1T MoE, 32B active) | a node of 8 × 80 GB or more |

Set `base_url` to your server's address. To run `favicon_analysis`, replace `vision_model` with a model that accepts images. The profiles suggest one for each model. When you change a model, update `vllm serve` and `model` together.

## Cloudflare Workers AI (no GPU)

[Workers AI](https://developers.cloudflare.com/workers-ai/) hosts open-weight models. The free plan gives 10,000 neurons a day, Cloudflare's unit of usage, and resets at 00:00 UTC. The paid plan bills per neuron ([pricing](https://developers.cloudflare.com/workers-ai/platform/pricing/)).

1. In the Cloudflare dashboard, create an API token with the Workers AI permission, and copy your account ID.
2. Put both in the environment or in `.env`, not in `config.yaml`:

    ```bash
    export CLOUDFLARE_ACCOUNT_ID=...
    export CLOUDFLARE_API_TOKEN=...
    ```

3. Run the pipeline:

    ```bash
    borges --llm workers-ai pipeline run
    ```

### When the quota runs out

Borges stops the pipeline at once and says so (HTTP 429, code 3036). Run the same command after the reset. The answers already received are in `cache_dir`, so Borges requests only the missing ones. A full run may take more than one day of the free quota.

"Capacity temporarily exceeded" (code 3040) is a different error. Borges waits `retry_delay`, and that answer counts as failed. If it happens often, lower `max_concurrency`.

### Models

| Stage | Model in the profile | Why |
|---|---|---|
| `as_detection` | `@cf/zai-org/glm-4.7-flash` | Cheap, 131k context, on the free plan |
| `favicon_analysis` | `@cf/meta/llama-4-scout-17b-16e-instruct` | Accepts images |

Larger models such as Kimi K2.6 and GLM-5.2 need the paid plan and answer HTTP 403 (code 5035) on the free one. Cloudflare scheduled the deprecation of `@cf/qwen/qwen3-30b-a3b-fp8` for 2026-11-20. Check the [model catalog](https://developers.cloudflare.com/workers-ai/models/) before you choose another.

### Tested behavior

Requests to the service in November 2026 showed the following:

- Llama 4 Scout accepts images through the OpenAI-compatible endpoint. It rejects `seed: 0` (error 5006), so the profile uses `seed: 1`.
- `chat_template_kwargs: {enable_thinking: false}` turns off GLM-4.7-Flash's reasoning.
- GLM-4.7-Flash may answer a bare list or `null` instead of `{"ASs": [...]}`. Borges accepts both.
- GLM-4.7-Flash has answered `null` for notes that name siblings. A regular expression still finds those written as `AS64497`. Compare a sample of results before you rely on this model.

These points are not verified:

- `structured_output`. Cloudflare documents [JSON mode](https://developers.cloudflare.com/workers-ai/features/json-mode/) for a few models only, so the profile leaves it off.
- The exact error body when the quota runs out. Borges looks for code 3036 or "daily free allocation".
- The number of neurons that a full run uses.
