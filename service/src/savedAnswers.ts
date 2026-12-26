import { readFileSync } from 'node:fs';
import type { ChatMessage, Model, TextBlock, ToolUseBlock } from './model.ts';

// Plays answers from a file, so the service runs without a key. Answer n is given after n tool rounds.
export function savedAnswers(file: string): Model {
  const answers = JSON.parse(readFileSync(file, 'utf8')) as (TextBlock | ToolUseBlock)[][];
  return {
    async answer({ messages }) {
      const answer = answers[toolRounds(messages)];
      if (!answer) throw new Error(`no saved answer for this step in ${file}`);
      return answer;
    },
  };
}

export function toolRounds(messages: ChatMessage[]): number {
  return messages.filter((m) => m.role === 'user' && m.content.some((b) => b.type === 'tool_result')).length;
}
