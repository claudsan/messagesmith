import { useRef, type ReactNode } from 'react';
import { useVirtualizer } from '@tanstack/react-virtual';

export interface TableColumn<T> {
  key: string;
  header: string;
  widthClass?: string;
  align?: 'left' | 'right';
  render: (row: T) => ReactNode;
}

export function VirtualMessageTable<T>({
  rows,
  columns,
  getKey,
  selectedKey,
  onSelect,
  emptyText,
  heightClass = 'h-64',
}: {
  rows: T[];
  columns: Array<TableColumn<T>>;
  getKey: (row: T, index: number) => string;
  selectedKey?: string | null;
  onSelect?: (row: T) => void;
  emptyText: string;
  heightClass?: string;
}) {
  const parentRef = useRef<HTMLDivElement>(null);

  const virtualizer = useVirtualizer({
    count: rows.length,
    getScrollElement: () => parentRef.current,
    estimateSize: () => 34,
    overscan: 10,
  });

  if (rows.length === 0) {
    return (
      <div className="rounded-lg border border-dashed border-line py-8 text-center text-xs text-fg-muted">
        {emptyText}
      </div>
    );
  }

  return (
    <div className="overflow-hidden rounded-lg border border-line bg-shell">
      {/* Cabeçalho fixo da tabela */}
      <div className="flex items-center border-b border-line bg-elevated px-3 py-2 font-mono text-[11px] font-semibold uppercase tracking-wider text-fg-muted">
        {columns.map((col) => (
          <div
            key={col.key}
            className={`${col.widthClass ?? 'flex-1'} ${
              col.align === 'right' ? 'text-right' : 'text-left'
            } truncate px-1.5`}
          >
            {col.header}
          </div>
        ))}
      </div>

      {/* Corpo virtualizado */}
      <div ref={parentRef} className={`${heightClass} overflow-y-auto`}>
        <div
          style={{
            height: `${virtualizer.getTotalSize()}px`,
            width: '100%',
            position: 'relative',
          }}
        >
          {virtualizer.getVirtualItems().map((vRow) => {
            const row = rows[vRow.index];
            const rowKey = getKey(row, vRow.index);
            const isSelected = selectedKey === rowKey;

            return (
              <div
                key={rowKey}
                onClick={() => onSelect?.(row)}
                style={{
                  position: 'absolute',
                  top: 0,
                  left: 0,
                  width: '100%',
                  height: `${vRow.size}px`,
                  transform: `translateY(${vRow.start}px)`,
                }}
                className={`flex cursor-pointer items-center border-b border-line/60 px-3 font-mono text-xs transition-colors ${
                  isSelected
                    ? 'bg-brand-soft text-fg'
                    : vRow.index % 2 === 0
                      ? 'bg-shell text-fg hover:bg-hover/60'
                      : 'bg-panel/40 text-fg hover:bg-hover/60'
                }`}
              >
                {columns.map((col) => (
                  <div
                    key={col.key}
                    className={`${col.widthClass ?? 'flex-1'} ${
                      col.align === 'right' ? 'text-right' : 'text-left'
                    } truncate px-1.5`}
                  >
                    {col.render(row)}
                  </div>
                ))}
              </div>
            );
          })}
        </div>
      </div>
    </div>
  );
}
