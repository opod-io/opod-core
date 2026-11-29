package agent

import "strings"

// Reasoning parsers (PLAN T33.2). vLLM and SGLang stream a reasoning model's
// thinking — DeepSeek-R1's and Qwen3's <think>…</think> — inside `content`
// unless they are started with that family's parser, so a client that reads
// OpenAI's `reasoning_content` shows the raw thinking as the answer. The
// parser's name is the catalog's (`reasoning_parser`, per engine, because the
// engines spell one family differently: vLLM deepseek_r1, SGLang
// deepseek-r1). llama.cpp extracts thinking on its own (`--reasoning-format`
// auto); its `off` is EngineFlags' (--reasoning-format none).
//
// The plan's worker flag `reasoning` is `auto` (the default: the catalog's
// parser when it names one) or `off` (no parser: thinking stays in content).
// An `extra` that already names a parser is the operator's and wins.

var reasoningParserFlag = map[string]string{"vllm": "--reasoning-parser", "sglang": "--reasoning-parser"}

// ReasoningParserArgs is the engine's own flags for parser under the plan's
// `reasoning` mode and raw `extra`: `--reasoning-parser <parser>` on vLLM and
// SGLang. Nil when mode is "off", parser is empty or not a plain token, the
// engine takes no such flag, or extra already names one. Exported for the
// leader's gang backends, which start the same engines.
func ReasoningParserArgs(engine, parser, mode, extra string) []string {
	parser = strings.TrimSpace(parser)
	flag, ok := reasoningParserFlag[engine]
	if !ok || strings.EqualFold(strings.TrimSpace(mode), "off") || parser == "" || !isToken(parser) || hasFlag(extra, flag) {
		return nil
	}
	return []string{flag, parser}
}

// reasoningParserArgs is ReasoningParserArgs for the model this worker
// launches, by its catalog id, with the plan's own flags.
func (s *Server) reasoningParserArgs(engine, modelID string) string {
	if s.ReasoningParser == nil {
		return ""
	}
	extra, _ := s.EngineFlags.get("extra")
	mode, _ := s.EngineFlags.get("reasoning")
	return shellQuoteAll(ReasoningParserArgs(engine, s.ReasoningParser(modelID, engine), mode, extra))
}
