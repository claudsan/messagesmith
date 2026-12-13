import { useEffect, useRef, useState, type ReactElement } from 'react';
import { useTranslation } from 'react-i18next';
import { FontAwesomeIcon } from '@fortawesome/react-fontawesome';
import { faCheck, faChevronDown } from '@fortawesome/free-solid-svg-icons';
import { setAppLanguage, type AppLanguage } from '@/i18n';

function FlagBr() {
  return (
    <svg viewBox="0 0 24 16" className="h-3.5 w-5 shrink-0 rounded-[2px] shadow-sm" aria-hidden="true">
      <rect width="24" height="16" fill="#009B3A" />
      <polygon points="12,2 21.5,8 12,14 2.5,8" fill="#FEDF00" />
      <circle cx="12" cy="8" r="3.4" fill="#002776" />
    </svg>
  );
}

function FlagUs() {
  return (
    <svg viewBox="0 0 24 16" className="h-3.5 w-5 shrink-0 rounded-[2px] shadow-sm" aria-hidden="true">
      <rect width="24" height="16" fill="#FFFFFF" />
      <rect y="0" width="24" height="2.3" fill="#B22234" />
      <rect y="4.6" width="24" height="2.3" fill="#B22234" />
      <rect y="9.2" width="24" height="2.3" fill="#B22234" />
      <rect y="13.7" width="24" height="2.3" fill="#B22234" />
      <rect width="10.5" height="9.2" fill="#3C3B6E" />
    </svg>
  );
}

function FlagEs() {
  return (
    <svg viewBox="0 0 24 16" className="h-3.5 w-5 shrink-0 rounded-[2px] shadow-sm" aria-hidden="true">
      <rect width="24" height="16" fill="#AA151B" />
      <rect y="4" width="24" height="8" fill="#F1BF00" />
    </svg>
  );
}

const LANGUAGES: Array<{ code: AppLanguage; label: string; Flag: () => ReactElement }> = [
  { code: 'pt-BR', label: 'PT-BR', Flag: FlagBr },
  { code: 'en', label: 'EN', Flag: FlagUs },
  { code: 'es-ES', label: 'ES-ES', Flag: FlagEs },
];

export function LanguageSwitcher() {
  const { i18n } = useTranslation();
  const [open, setOpen] = useState(false);
  const containerRef = useRef<HTMLDivElement>(null);

  const current = LANGUAGES.find((l) => l.code === i18n.language) ?? LANGUAGES[0];
  const CurrentFlag = current.Flag;

  useEffect(() => {
    const onDocClick = (e: MouseEvent) => {
      if (containerRef.current && !containerRef.current.contains(e.target as Node)) {
        setOpen(false);
      }
    };
    document.addEventListener('mousedown', onDocClick);
    return () => document.removeEventListener('mousedown', onDocClick);
  }, []);

  return (
    <div ref={containerRef} className="relative mr-1">
      <button
        type="button"
        onClick={() => setOpen((v) => !v)}
        className="flex items-center gap-1.5 rounded-md border border-line bg-shell px-2 py-1 font-mono text-[11px] text-fg hover:bg-hover"
        aria-label="Language"
      >
        <CurrentFlag />
        <span>{current.label}</span>
        <FontAwesomeIcon icon={faChevronDown} className="h-2.5 w-2.5 text-fg-muted" />
      </button>

      {open && (
        <div className="absolute right-0 z-50 mt-1 w-28 rounded-lg border border-line bg-panel p-1 shadow-panel">
          {LANGUAGES.map(({ code, label, Flag }) => {
            const active = code === current.code;
            return (
              <button
                key={code}
                type="button"
                onClick={() => {
                  setAppLanguage(code);
                  setOpen(false);
                }}
                className={`flex w-full items-center justify-between rounded-md px-2 py-1.5 font-mono text-[11px] ${
                  active ? 'bg-elevated text-brand' : 'text-fg hover:bg-hover'
                }`}
              >
                <span className="flex items-center gap-2">
                  <Flag />
                  {label}
                </span>
                {active && <FontAwesomeIcon icon={faCheck} className="h-2.5 w-2.5 text-brand" />}
              </button>
            );
          })}
        </div>
      )}
    </div>
  );
}
