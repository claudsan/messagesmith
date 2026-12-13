import { useState, type MouseEvent } from 'react';

export function useResizablePane(storageKey: string, defaultSize: number, min: number, max: number) {
  const [size, setSize] = useState<number>(() => {
    try {
      const raw = Number(localStorage.getItem(storageKey));
      return Number.isFinite(raw) && raw >= min && raw <= max ? raw : defaultSize;
    } catch {
      return defaultSize;
    }
  });

  const updateSize = (next: number) => {
    const clamped = Math.min(max, Math.max(min, Math.round(next)));
    setSize(clamped);
    try {
      localStorage.setItem(storageKey, String(clamped));
    } catch {
      // Ignora erro de storage
    }
  };

  const resetSize = () => updateSize(defaultSize);

  return { size, updateSize, resetSize };
}

export function SplitResizer({
  direction,
  currentSize,
  onResize,
  onReset,
}: {
  direction: 'vertical' | 'horizontal';
  currentSize: number;
  onResize: (nextSize: number) => void;
  onReset: () => void;
}) {
  const handleMouseDown = (e: MouseEvent) => {
    e.preventDefault();
    const startPos = direction === 'vertical' ? e.clientX : e.clientY;
    const startSize = currentSize;

    const onMove = (moveEv: globalThis.MouseEvent) => {
      const delta = (direction === 'vertical' ? moveEv.clientX : moveEv.clientY) - startPos;
      onResize(startSize + delta);
    };

    const onUp = () => {
      window.removeEventListener('mousemove', onMove);
      window.removeEventListener('mouseup', onUp);
    };

    window.addEventListener('mousemove', onMove);
    window.addEventListener('mouseup', onUp);
  };

  if (direction === 'vertical') {
    return (
      <div
        onMouseDown={handleMouseDown}
        onDoubleClick={onReset}
        title="Arraste para redimensionar painel (duplo clique para resetar)"
        className="group relative z-10 w-1.5 shrink-0 cursor-col-resize bg-transparent transition-colors hover:bg-brand/50"
      >
        <div className="mx-auto h-full w-px bg-line group-hover:bg-brand" />
      </div>
    );
  }

  return (
    <div
      onMouseDown={handleMouseDown}
      onDoubleClick={onReset}
      title="Arraste para redimensionar altura (duplo clique para resetar)"
      className="group relative z-10 my-1 h-1.5 w-full cursor-row-resize bg-transparent transition-colors hover:bg-brand/50"
    >
      <div className="my-auto h-px w-full bg-line group-hover:bg-brand" />
    </div>
  );
}
