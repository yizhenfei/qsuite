import { createContext, useContext } from 'react';
import type { MouseEvent, ReactNode } from 'react';

export type NavigateHref = (href: string, options?: { replace?: boolean }) => void;

export const NavigationContext = createContext<NavigateHref>((href, options) => {
  if (options?.replace) {
    window.location.replace(href);
  } else {
    window.location.assign(href);
  }
});

export function useNavigate() {
  return useContext(NavigationContext);
}

export function AppLink({
  href,
  className,
  title,
  stopPropagation = false,
  children,
}: {
  href: string;
  className?: string;
  title?: string;
  stopPropagation?: boolean;
  children: ReactNode;
}) {
  const navigateHref = useNavigate();

  function handleClick(event: MouseEvent<HTMLAnchorElement>) {
    if (stopPropagation) event.stopPropagation();
    if (
      event.defaultPrevented
      || event.button !== 0
      || event.metaKey
      || event.ctrlKey
      || event.shiftKey
      || event.altKey
    ) {
      return;
    }
    const url = new URL(href, window.location.origin);
    if (url.origin !== window.location.origin) return;
    event.preventDefault();
    navigateHref(`${url.pathname}${url.search}${url.hash}`);
  }

  return (
    <a className={className} href={href} title={title} onClick={handleClick}>
      {children}
    </a>
  );
}
