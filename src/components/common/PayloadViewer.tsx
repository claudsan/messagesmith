import { useState } from 'react';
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

function tryFormatJson(str: string): string {
  try {
    return JSON.stringify(JSON.parse(str), null, 2);
  } catch {
    return str;
  }
}

export function PayloadViewer({ value }: { value: string | null }) {
  const [mode, setMode] = useState<ViewMode>('raw');
  const [copied, setCopied] = useState(false);

  if (value === null) {
    return <span className="font-mono text-[11px] italic text-fg-subtle">&lt;null&gt;</span>;
  }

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
            onClick={() => setMode(m)}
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
          title="Copiar payload"
        >
          {copied ? <Check className="h-3 w-3 text-ok" /> : <Copy className="h-3 w-3" />}
          {copied ? 'Copiado' : 'Copiar'}
        </button>
      </div>
      <pre className="max-h-48 overflow-auto whitespace-pre-wrap rounded border border-line/60 bg-panel/60 p-2 font-mono text-[11px] text-fg selectable">
        {displayed}
      </pre>
    </div>
  );
}
