import { useRef, useState, type MouseEvent, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { useVirtualizer } from '@tanstack/react-virtual';

export interface TableColumn<T> {
  key: string;
  header: string;
  defaultWidth?: number;
  minWidth?: number;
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
  const { t } = useTranslation();
  const parentRef = useRef<HTMLDivElement>(null);
  const [colWidths, setColWidths] = useState<Record<string, number>>(() => {
    const initial: Record<string, number> = {};
    for (const col of columns) {
      if (col.defaultWidth !== undefined) initial[col.key] = col.defaultWidth;
    }
    return initial;
  });

  const virtualizer = useVirtualizer({
    count: rows.length,
    getScrollElement: () => parentRef.current,
    estimateSize: () => 34,
    overscan: 10,
  });

  const startResize = (e: MouseEvent, col: TableColumn<T>) => {
    e.preventDefault();
    e.stopPropagation();
    const headerEl = (e.currentTarget as HTMLElement).parentElement;
    const startWidth = colWidths[col.key] ?? headerEl?.getBoundingClientRect().width ?? 120;
    const startX = e.clientX;
    const minW = col.minWidth ?? 48;

    const onMove = (moveEv: globalThis.MouseEvent) => {
      const next = Math.max(minW, Math.round(startWidth + (moveEv.clientX - startX)));
      setColWidths((prev) => ({ ...prev, [col.key]: next }));
    };

    const onUp = () => {
      window.removeEventListener('mousemove', onMove);
      window.removeEventListener('mouseup', onUp);
    };

    window.addEventListener('mousemove', onMove);
    window.addEventListener('mouseup', onUp);
  };

  const resetColumn = (col: TableColumn<T>) => {
    setColWidths((prev) => {
      const next = { ...prev };
      if (col.defaultWidth !== undefined) next[col.key] = col.defaultWidth;
      else delete next[col.key];
      return next;
    });
  };

  const getCellStyle = (col: TableColumn<T>) => {
    const w = colWidths[col.key];
    return w !== undefined ? { width: `${w}px`, minWidth: `${w}px`, maxWidth: `${w}px` } : undefined;
  };

  const getCellClass = (col: TableColumn<T>, isLast: boolean) => {
    const hasExplicitWidth = colWidths[col.key] !== undefined;
    const widthCls = hasExplicitWidth ? 'shrink-0' : (col.widthClass ?? 'min-w-[360px] flex-1');
    const borderCls = isLast ? '' : 'border-r border-[color:var(--grid-line)]';
    return `${widthCls} ${borderCls} ${col.align === 'right' ? 'text-right' : 'text-left'} overflow-hidden whitespace-nowrap px-2`;
  };

  if (rows.length === 0) {
    return (
      <div className="rounded-lg border border-dashed border-line py-8 text-center text-xs text-fg-muted">
        {emptyText}
      </div>
    );
  }

  return (
    <div className={`${heightClass} flex flex-col overflow-x-auto overflow-y-hidden rounded-lg border border-line bg-shell`}>
      <div className="flex min-h-0 min-w-max flex-1 flex-col">
        {/* Cabeçalho fixo da tabela com alças de redimensionamento */}
        <div className="flex shrink-0 items-stretch border-b border-[color:var(--grid-line)] bg-elevated font-mono text-[11px] font-semibold uppercase tracking-wider text-fg-muted">
          {columns.map((col, idx) => (
            <div
              key={col.key}
              style={getCellStyle(col)}
              className={`relative flex items-center py-2 ${getCellClass(col, idx === columns.length - 1)} ${
                col.align === 'right' ? 'justify-end' : 'justify-start'
              }`}
            >
              <span>{col.header}</span>
              {idx < columns.length - 1 && (
                <div
                  onMouseDown={(e) => startResize(e, col)}
                  onDoubleClick={() => resetColumn(col)}
                  title={t('common.resizeColumn')}
                  className="absolute right-0 top-0 h-full w-1.5 cursor-col-resize rounded hover:bg-brand/70"
                />
              )}
            </div>
          ))}
        </div>

        {/* Corpo virtualizado */}
        <div ref={parentRef} className="min-h-0 flex-1 overflow-y-auto">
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
                  className={`flex cursor-pointer items-stretch border-b border-[color:var(--grid-line)] font-mono text-xs transition-colors ${
                    isSelected
                      ? 'bg-brand-soft text-fg'
                      : vRow.index % 2 === 0
                        ? 'bg-shell text-fg hover:bg-hover/60'
                        : 'bg-panel/40 text-fg hover:bg-hover/60'
                  }`}
                >
                  {columns.map((col, idx) => (
                    <div
                      key={col.key}
                      style={getCellStyle(col)}
                      className={`flex items-center ${getCellClass(col, idx === columns.length - 1)} ${
                        col.align === 'right' ? 'justify-end' : 'justify-start'
                      }`}
                    >
                      <span className="min-w-0 truncate">{col.render(row)}</span>
                    </div>
                  ))}
                </div>
              );
            })}
          </div>
        </div>
      </div>
    </div>
  );
}
