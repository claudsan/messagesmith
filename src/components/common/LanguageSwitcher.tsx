import { useEffect, useRef, useState, type ReactElement } from 'react';
import { useTranslation } from 'react-i18next';
import { FontAwesomeIcon } from '@fortawesome/react-fontawesome';
import { faChevronDown } from '@fortawesome/free-solid-svg-icons';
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
      <circle cx="3" cy="2.5" r="0.6" fill="#FFFFFF" />
      <circle cx="6" cy="2.5" r="0.6" fill="#FFFFFF" />
      <circle cx="8.5" cy="2.5" r="0.6" fill="#FFFFFF" />
      <circle cx="4.5" cy="4.6" r="0.6" fill="#FFFFFF" />
      <circle cx="7.2" cy="4.6" r="0.6" fill="#FFFFFF" />
      <circle cx="3" cy="6.8" r="0.6" fill="#FFFFFF" />
      <circle cx="6" cy="6.8" r="0.6" fill="#FFFFFF" />
      <circle cx="8.5" cy="6.8" r="0.6" fill="#FFFFFF" />
    </svg>
  );
}

function FlagEs() {
  return (
    <svg viewBox="0 0 24 16" className="h-3.5 w-5 shrink-0 rounded-[2px] shadow-sm" aria-hidden="true">
      <rect width="24" height="16" fill="#AA151B" />
      <rect y="4" width="24" height="8" fill="#F1BF00" />
      <rect x="5" y="6" width="2.4" height="3.6" rx="0.4" fill="#AA151B" />
    </svg>
  );
}

const LANGUAGES: Array<{ code: AppLanguage; name: string; shortCode: string; Flag: () => ReactElement }> = [
  { code: 'pt-BR', name: 'Português', shortCode: 'PT-BR', Flag: FlagBr },
  { code: 'en', name: 'English', shortCode: 'EN-US', Flag: FlagUs },
  { code: 'es-ES', name: 'Español', shortCode: 'ES-ES', Flag: FlagEs },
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
        className="flex items-center gap-1.5 rounded-md border border-line bg-shell px-2.5 py-1 font-mono text-[11px] font-medium text-fg hover:bg-hover focus:border-brand focus:outline-none"
        aria-label="Language"
      >
        <CurrentFlag />
        <span>{current.shortCode}</span>
        <FontAwesomeIcon
          icon={faChevronDown}
          className={`h-2.5 w-2.5 text-fg-muted transition-transform ${open ? 'rotate-180' : ''}`}
        />
      </button>

      {open && (
        <div className="absolute right-0 z-50 mt-1.5 w-48 rounded-xl border border-line bg-panel p-1.5 shadow-panel">
          {LANGUAGES.map(({ code, name, shortCode, Flag }) => {
            const active = code === current.code;
            return (
              <button
                key={code}
                type="button"
                onClick={() => {
                  setAppLanguage(code);
                  setOpen(false);
                }}
                className={`flex w-full items-center justify-between rounded-lg px-2.5 py-2 text-xs transition-colors ${
                  active
                    ? 'bg-brand-soft font-semibold text-brand'
                    : 'text-fg hover:bg-hover'
                }`}
              >
                <span className="flex items-center gap-2.5">
                  <Flag />
                  <span>{name}</span>
                </span>
                <span className="font-mono text-[10px] text-fg-muted">{shortCode}</span>
              </button>
            );
          })}
        </div>
      )}
    </div>
  );
}
