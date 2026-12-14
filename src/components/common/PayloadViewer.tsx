import { useMemo, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Copy, Check } from 'lucide-react';

type ViewMode = 'raw' | 'json' | 'hex';

function toHex(str: string): string {
  const bytes = new TextEncoder().encode(str);
  const lines: string[] = [];
  for (let i = 0; i < bytes.length; i += 16) {
    const slice = bytes.slice(i, i + 16);
    const hex = Array.from(slice)
      .map((b) => b.toString(16).padStart(2, '0'))
      .join(' ');
    const ascii = Array.from(slice)
      .map((b) => (b >= 32 && b <= 126 ? String.fromCharCode(b) : '.'))
      .join('');
    lines.push(`${i.toString(16).padStart(6, '0')}  ${hex.padEnd(47, ' ')}  |${ascii}|`);
  }
  return lines.join('\n');
}

function isJsonPayload(str: string): boolean {
  const trimmed = str.trim();
  if (!trimmed.startsWith('{') && !trimmed.startsWith('[')) return false;
  try {
    JSON.parse(trimmed);
    return true;
  } catch {
    return false;
  }
}

function tryFormatJson(str: string): string {
  try {
    return JSON.stringify(JSON.parse(str), null, 2);
  } catch {
    return str;
  }
}

const BRACKET_COLORS = [
  'text-yellow-400',
  'text-purple-400',
  'text-sky-400',
];

const JSON_TOKEN_RE =
  /("(?:\\u[\da-fA-F]{4}|\\[^u]|[^\\"])*"(?:\s*:)?|\b(?:true|false|null)\b|-?\d+(?:\.\d*)?(?:[eE][+-]?\d+)?|[{}\[\]])/g;

function highlightJsonLines(formatted: string): ReactNode[] {
  let depth = 0;
  return formatted.split('\n').map((line, lineIdx) => {
    const nodes: ReactNode[] = [];
    let lastIdx = 0;
    let match: RegExpExecArray | null;
    JSON_TOKEN_RE.lastIndex = 0;

    while ((match = JSON_TOKEN_RE.exec(line)) !== null) {
      if (match.index > lastIdx) {
        nodes.push(
          <span key={`p-${lastIdx}`} className="text-fg-muted">
            {line.slice(lastIdx, match.index)}
          </span>,
        );
      }

      const token = match[0];
      let cls = 'text-amber-300'; // número

      if (token === '{' || token === '[') {
        cls = BRACKET_COLORS[depth % BRACKET_COLORS.length];
        depth += 1;
      } else if (token === '}' || token === ']') {
        depth = Math.max(0, depth - 1);
        cls = BRACKET_COLORS[depth % BRACKET_COLORS.length];
      } else if (token.startsWith('"')) {
        if (token.endsWith(':')) {
          const colonIdx = token.lastIndexOf(':');
          nodes.push(
            <span key={`k-${match.index}`} className="text-sky-400">
              {token.slice(0, colonIdx)}
            </span>,
            <span key={`c-${match.index}`} className="text-fg-muted">
              {token.slice(colonIdx)}
            </span>,
          );
          lastIdx = match.index + token.length;
          continue;
        }
        cls = 'text-emerald-400';
      } else if (token === 'true' || token === 'false' || token === 'null') {
        cls = 'text-violet-400';
      }

      nodes.push(
        <span key={`t-${match.index}`} className={cls}>
          {token}
        </span>,
      );
      lastIdx = match.index + token.length;
    }

    if (lastIdx < line.length) {
      nodes.push(
        <span key={`e-${lastIdx}`} className="text-fg-muted">
          {line.slice(lastIdx)}
        </span>,
      );
    }

    return (
      <div key={lineIdx} className="flex leading-5">
        <span className="w-9 shrink-0 select-none pr-3 text-right text-fg-subtle">
          {lineIdx + 1}
        </span>
        <span className="min-w-0 flex-1 whitespace-pre-wrap break-all">{nodes}</span>
      </div>
    );
  });
}

export function PayloadViewer({ value }: { value: string | null }) {
  const { t } = useTranslation();
  const looksLikeJson = useMemo(() => (value ? isJsonPayload(value) : false), [value]);
  const [modeOverride, setModeOverride] = useState<ViewMode | null>(null);
  const [copied, setCopied] = useState(false);

  if (value === null) {
    return <span className="font-mono text-[11px] italic text-fg-subtle">&lt;null&gt;</span>;
  }

  const mode: ViewMode = modeOverride ?? (looksLikeJson ? 'json' : 'raw');
  const displayed =
    mode === 'json' ? tryFormatJson(value) : mode === 'hex' ? toHex(value) : value;

  const handleCopy = async () => {
    await navigator.clipboard.writeText(displayed);
    setCopied(true);
    setTimeout(() => setCopied(false), 1200);
  };

  return (
    <div className="mt-1.5">
      <div className="mb-1 flex items-center justify-end gap-1">
        {(['raw', 'json', 'hex'] as const).map((m) => (
          <button
            key={m}
            type="button"
            onClick={() => setModeOverride(m)}
            className={`rounded px-1.5 py-0.5 font-mono text-[10px] uppercase ${
              mode === m ? 'bg-brand text-white' : 'bg-elevated text-fg-muted hover:text-fg'
            }`}
          >
            {m}
          </button>
        ))}
        <button
          type="button"
          onClick={() => void handleCopy()}
          className="flex items-center gap-1 rounded bg-elevated px-1.5 py-0.5 font-mono text-[10px] text-fg-muted hover:text-fg"
          title={t('common.copyPayload')}
        >
          {copied ? <Check className="h-3 w-3 text-ok" /> : <Copy className="h-3 w-3" />}
          {copied ? t('common.copied') : t('common.copy')}
        </button>
      </div>
      <div className="max-h-64 overflow-auto rounded border border-line/60 bg-shell p-2.5 font-mono text-[11px] text-fg selectable">
        {mode === 'json' ? (
          highlightJsonLines(displayed)
        ) : (
          <pre className="whitespace-pre-wrap leading-5">{displayed}</pre>
        )}
      </div>
    </div>
  );
}
