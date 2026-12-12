import { useEffect, useState, type FormEvent } from 'react';
import { api, ApiRequestError } from '../api/client';
import { BrandMark, errorMessage } from './ui';

type Props = { expired: boolean; onLogin: (username: string) => void };

export default function LoginView({ expired, onLogin }: Props) {
  const [visible, setVisible] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState(expired ? '登录状态已失效，请重新登录' : '');
  const [deadline, setDeadline] = useState(0);
  const [seconds, setSeconds] = useState(0);

  useEffect(() => {
    if (!deadline) return;
    const id = window.setInterval(() => {
      const left = Math.max(0, Math.ceil((deadline - Date.now()) / 1000));
      setSeconds(left);
      if (!left) setDeadline(0);
    }, 250);
    return () => window.clearInterval(id);
  }, [deadline]);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (busy || seconds) return;
    const fields = new FormData(event.currentTarget);
    setBusy(true);
    setError('');
    try {
      const result = await api.login(String(fields.get('username')), String(fields.get('password')));
      onLogin(result.username);
    } catch (cause) {
      if (cause instanceof ApiRequestError && cause.status === 429 && cause.retryAfterSecs) {
        setSeconds(cause.retryAfterSecs);
        setDeadline(Date.now() + cause.retryAfterSecs * 1000);
      } else {
        setError(errorMessage(cause));
      }
    } finally {
      setBusy(false);
    }
  }

  return (
    <main className="auth-screen">
      <form className="login-card surface" aria-label="登录 QSuite" onSubmit={submit}>
        <div className="brand">
          <BrandMark size={24} />
          <span className="brand-divider" aria-hidden="true" />
          <span className="brand-name">QSUITE</span>
        </div>
        <label>用户名
          <input name="username" autoComplete="username" autoCapitalize="none" spellCheck={false} required />
        </label>
        <div>
          <label htmlFor="login-password">密码</label>
          <div className="login-password">
            <input id="login-password" type={visible ? 'text' : 'password'} name="password"
              autoComplete="current-password" required />
            <button type="button" className="text-button muted" aria-label={visible ? '隐藏密码' : '显示密码'}
              onClick={() => setVisible(!visible)}>{visible ? '隐藏' : '显示'}</button>
          </div>
        </div>
        {(seconds > 0 || error) && (
          <div className={`login-banner ${seconds ? 'amber' : 'red'}`} role="alert">
            {seconds ? `登录失败次数过多，请在 ${seconds} 秒后重试` : error}
          </div>
        )}
        <button type="submit" className="button primary" disabled={busy || seconds > 0}>
          {busy ? '登录中…' : '登录'}
        </button>
      </form>
    </main>
  );
}
