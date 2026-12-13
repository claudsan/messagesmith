import { useRef, type ReactNode } from 'react';
import { useVirtualizer } from '@tanstack/react-virtual';

export function VirtualMessageList<T>({
  items,
  getKey,
  emptyText,
  maxHeightClass = 'h-72',
  renderItem,
}: {
  items: T[];
  getKey: (item: T, index: number) => string;
  emptyText: string;
  maxHeightClass?: string;
  renderItem: (item: T, index: number) => ReactNode;
}) {
  const parentRef = useRef<HTMLDivElement>(null);

  const virtualizer = useVirtualizer({
    count: items.length,
    getScrollElement: () => parentRef.current,
    estimateSize: () => 110,
    overscan: 6,
  });

  if (items.length === 0) {
    return <p className="py-6 text-center text-xs text-fg-muted">{emptyText}</p>;
  }

  return (
    <div ref={parentRef} className={`${maxHeightClass} overflow-y-auto pr-1`}>
      <div
        style={{
          height: `${virtualizer.getTotalSize()}px`,
          width: '100%',
          position: 'relative',
        }}
      >
        {virtualizer.getVirtualItems().map((vRow) => {
          const item = items[vRow.index];
          return (
            <div
              key={getKey(item, vRow.index)}
              data-index={vRow.index}
              ref={virtualizer.measureElement}
              style={{
                position: 'absolute',
                top: 0,
                left: 0,
                width: '100%',
                transform: `translateY(${vRow.start}px)`,
              }}
              className="pb-2"
            >
              {renderItem(item, vRow.index)}
            </div>
          );
        })}
      </div>
    </div>
  );
}
