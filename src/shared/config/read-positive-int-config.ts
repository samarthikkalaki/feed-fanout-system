import { ConfigService } from '@nestjs/config';

// Reads a required positive-integer env var; refuses to boot otherwise.
// getOrThrow fails on a missing value; anything that isn't an integer >= 1
// fails here, with the variable name and the raw value in the message.
export function readPositiveIntConfig(
  configService: ConfigService,
  name: string,
): number {
  const value = configService.getOrThrow<string>(name);
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed < 1) {
    throw new Error(`${name} must be a positive integer, got "${value}"`);
  }
  return parsed;
}
