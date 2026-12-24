import { CloseCode } from "./types.ts";

export type PiccoloErrorCode =
  | "invalid_argument"
  | "invalid_state"
  | "closed"
  | "e2ee_unsupported"
  | "protocol"
  | "transport"
  | "timeout"
  | "unauthorized"
  | "forbidden"
  | "unavailable";

export class PiccoloError extends Error {
  readonly code: PiccoloErrorCode;
  readonly closeCode: CloseCode | undefined;

  constructor(
    code: PiccoloErrorCode,
    message: string,
    options?: { closeCode?: CloseCode; cause?: unknown },
  ) {
    super(message, options?.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = "PiccoloError";
    this.code = code;
    this.closeCode = options?.closeCode;
  }
}

export const CloseAction = {
  Terminal: "terminal",
  RetryBackoff: "retry_backoff",
  RefreshToken: "refresh_token",
} as const;
export type CloseAction = (typeof CloseAction)[keyof typeof CloseAction];

/** Derive client reconnect behavior solely from `code`. Unknown codes fail closed to terminal. */
export function actionForCloseCode(code: number): CloseAction {
  switch (code) {
    case CloseCode.Drain:
    case CloseCode.CallFull:
    case CloseCode.Unavailable:
      return CloseAction.RetryBackoff;
    case CloseCode.ResumeExpired:
    case CloseCode.Unauthorized:
      return CloseAction.RefreshToken;
    default:
      return CloseAction.Terminal;
  }
}
