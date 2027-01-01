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
