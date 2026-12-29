'use client';

/**
 * Shared Select primitive matching ui/Input styling, with an optional
 * searchable APG combobox mode for long option lists.
 */

import React from 'react';
import { ChevronDown } from 'lucide-react';
import { inputClasses, type InputSize } from '../../lib/ui';

export interface SelectOption {
  value: string;
  label: string;
  hint?: string;
  disabled?: boolean;
}

export interface SelectProps {
  label: string;
  hideLabel?: boolean;
  hint?: string;
  error?: string | null;
  size?: InputSize;
  options: SelectOption[];
  value: string;
  onChange: (value: string) => void;
  placeholder?: string;
  disabled?: boolean;
  searchable?: boolean;
  id?: string;
  name?: string;
  className?: string;
  containerClassName?: string;
}

export function Select({
  label,
  hideLabel = false,
  hint,
  error,
  size = 'md',
  options,
  value,
  onChange,
  placeholder = 'Select…',
  disabled = false,
  searchable = false,
  id,
  name,
  className,
  containerClassName,
}: SelectProps) {
  const auto = React.useId();
  const fieldId = id ?? auto;
  const noteId = `${fieldId}-note`;
  const listId = `${fieldId}-listbox`;
  const note = error || hint;

  const [open, setOpen] = React.useState(false);
  const [query, setQuery] = React.useState('');
  const [cursor, setCursor] = React.useState(0);
  const wrapperRef = React.useRef<HTMLDivElement>(null);

  const selected = React.useMemo(
    () => options.find((o) => o.value === value) ?? null,
    [options, value],
  );

  const filtered = React.useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return options;
    return options.filter(
      (o) => o.label.toLowerCase().includes(q) || o.value.toLowerCase().includes(q) || (o.hint ?? '').toLowerCase().includes(q),
    );
  }, [options, query]);

  React.useEffect(() => {
    const firstEnabled = filtered.findIndex((o) => !o.disabled);
    setCursor(firstEnabled >= 0 ? firstEnabled : 0);
  }, [filtered, open]);

  React.useEffect(() => {
    if (!open) return;
    const onPointer = (e: MouseEvent) => {
      if (wrapperRef.current && !wrapperRef.current.contains(e.target as Node)) {
        setOpen(false);
        setQuery('');
      }
    };
    document.addEventListener('mousedown', onPointer);
    return () => document.removeEventListener('mousedown', onPointer);
  }, [open]);

  if (!searchable) {
    return (
      <div className={['flex flex-col gap-1', containerClassName].filter(Boolean).join(' ')}>
        <label htmlFor={fieldId} className={hideLabel ? 'sr-only' : 'text-sm font-semibold text-ink'}>
          {label}
        </label>
        <div className="relative">
          <select
            id={fieldId}
            name={name}
            value={value}
            disabled={disabled}
            aria-invalid={error ? true : undefined}
            aria-describedby={note ? noteId : undefined}
            onChange={(e) => onChange(e.target.value)}
            className={inputClasses(size, Boolean(error), `min-h-6 appearance-none pr-8 ${className ?? ''}`)}
          >
            {placeholder && !options.some((o) => o.value === '') && (
              <option value="" disabled={Boolean(value)}>
                {placeholder}
              </option>
            )}
            {options.map((o) => (
              <option key={o.value} value={o.value} disabled={o.disabled}>
                {o.label}
              </option>
            ))}
          </select>
          <ChevronDown
            aria-hidden="true"
            className="pointer-events-none absolute right-2.5 top-1/2 h-4 w-4 -translate-y-1/2 text-ink-mute"
          />
        </div>
        {note && (
          <p id={noteId} role={error ? 'alert' : undefined} className={`text-micro ${error ? 'text-caution' : 'text-ink-mute'}`}>
            {note}
          </p>
        )}
      </div>
    );
  }

  const activeOpt = filtered[cursor];
  const activeId = open && activeOpt && !activeOpt.disabled ? `${fieldId}-opt-${cursor}` : undefined;

  const commit = (opt: SelectOption) => {
    if (opt.disabled) return;
    onChange(opt.value);
    setOpen(false);
    setQuery('');
  };

  const stepOption = (dir: 1 | -1) => {
    if (filtered.length === 0) return;
    let next = cursor;
    for (let i = 0; i < filtered.length; i += 1) {
      next = Math.min(filtered.length - 1, Math.max(0, next + dir));
      if (!filtered[next]?.disabled) {
        setCursor(next);
        return;
      }
      if ((dir === 1 && next === filtered.length - 1) || (dir === -1 && next === 0)) break;
    }
  };

  return (
    <div
      ref={wrapperRef}
      onBlur={(e) => {
        if (open && !wrapperRef.current?.contains(e.relatedTarget as Node | null)) {
          setOpen(false);
          setQuery('');
        }
      }}
      className={['relative flex flex-col gap-1', containerClassName].filter(Boolean).join(' ')}
    >
      <label htmlFor={fieldId} className={hideLabel ? 'sr-only' : 'text-sm font-semibold text-ink'}>
        {label}
      </label>
      <div className="relative">
        <input
          id={fieldId}
          name={name}
          type="text"
          role="combobox"
          aria-autocomplete="list"
          aria-expanded={open}
          aria-controls={listId}
          aria-activedescendant={activeId}
          aria-invalid={error ? true : undefined}
          aria-describedby={note ? noteId : undefined}
          disabled={disabled}
          value={open ? query : (selected?.label ?? '')}
          placeholder={selected?.label ?? placeholder}
          onFocus={() => setOpen(true)}
          onClick={() => {
            if (!disabled && !open) setOpen(true);
          }}
          onChange={(e) => {
            setQuery(e.target.value);
            if (!open) setOpen(true);
          }}
          onKeyDown={(e) => {
            if (e.key === 'ArrowDown') {
              e.preventDefault();
              if (!open) setOpen(true);
              else stepOption(1);
            } else if (e.key === 'ArrowUp') {
              e.preventDefault();
              if (!open) setOpen(true);
              else stepOption(-1);
            } else if (e.key === 'Enter' && open && activeOpt) {
              e.preventDefault();
              commit(activeOpt);
            } else if (e.key === 'Escape' && open) {
              e.preventDefault();
              e.stopPropagation();
              setOpen(false);
              setQuery('');
            }
          }}
          className={inputClasses(size, Boolean(error), `min-h-6 pr-8 ${className ?? ''}`)}
        />
        <ChevronDown
          aria-hidden="true"
          className="pointer-events-none absolute right-2.5 top-1/2 h-4 w-4 -translate-y-1/2 text-ink-mute"
        />
      </div>
      {open && (
        <ul
          id={listId}
          role="listbox"
          aria-label={label}
          className="absolute left-0 right-0 top-full z-40 mt-1 max-h-60 overflow-y-auto border border-line-strong bg-page py-1 shadow-overlay"
        >
          {filtered.length === 0 ? (
            <li className="px-3 py-2 text-micro text-ink-mute">No matches</li>
          ) : (
            filtered.map((opt, idx) => {
              const isSelected = opt.value === value;
              const isActive = idx === cursor;
              return (
                <li
                  key={opt.value}
                  id={`${fieldId}-opt-${idx}`}
                  role="option"
                  aria-selected={isSelected}
                  aria-disabled={opt.disabled || undefined}
                  onMouseEnter={() => setCursor(idx)}
                  onMouseDown={(e) => {
                    e.preventDefault();
                    commit(opt);
                  }}
                  className={`flex min-h-6 cursor-pointer items-center justify-between gap-2 px-3 py-1.5 text-sm ${
                    opt.disabled
                      ? 'cursor-not-allowed opacity-50'
                      : isActive
                        ? 'bg-accent-dim text-accent'
                        : isSelected
                          ? 'bg-raised font-semibold text-ink'
                          : 'text-ink-dim hover:bg-raised'
                  }`}
                >
                  <span className="truncate">{opt.label}</span>
                  {opt.hint && <span className="shrink-0 text-micro text-ink-mute">{opt.hint}</span>}
                </li>
              );
            })
          )}
        </ul>
      )}
      {note && (
        <p id={noteId} role={error ? 'alert' : undefined} className={`text-micro ${error ? 'text-caution' : 'text-ink-mute'}`}>
          {note}
        </p>
      )}
    </div>
  );
}

export default Select;
