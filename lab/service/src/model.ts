// The part of a chat model's interface that the assistant needs.
export type TextBlock = { type: 'text'; text: string };
export type ToolUseBlock = { type: 'tool_use'; id: string; name: string; input: unknown };
export type ToolResultBlock = { type: 'tool_result'; tool_use_id: string; content: string; is_error: boolean };

export type ChatMessage =
  | { role: 'user'; content: (TextBlock | ToolResultBlock)[] }
  | { role: 'assistant'; content: (TextBlock | ToolUseBlock)[] };

export type ModelRequest = { system: string; messages: ChatMessage[]; tools: ToolDefinition[] };
export type ToolDefinition = { name: string; description: string; inputSchema: unknown };

export interface Model {
  answer(request: ModelRequest): Promise<(TextBlock | ToolUseBlock)[]>;
}
