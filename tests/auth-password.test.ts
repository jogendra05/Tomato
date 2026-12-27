import { describe, expect, it } from 'vitest';
import { DUMMY_PASSWORD_HASH, hashPassword, verifyPassword } from '../src/modules/auth/password.js';

describe('password hashes', () => {
  it('accepts only the right password and never repeats a hash', async () => {
    const [first, second] = await Promise.all([
      hashPassword('tomato123'),
      hashPassword('tomato123'),
    ]);
    expect(first).not.toBe(second);
    expect(first).not.toContain('tomato123');
    expect(await verifyPassword('tomato123', first)).toBe(true);
    expect(await verifyPassword('tomato123', second)).toBe(true);
    for (const wrong of ['tomato124', 'Tomato123', 'tomato123 ', '']) {
      expect(await verifyPassword(wrong, first)).toBe(false);
    }
  });

  it('uses the parameters stored in the hash', async () => {
    // From RFC 7914: scrypt("password", "NaCl", N=1024, r=8, p=16).
    const key = Buffer.from(
      'fdbabe1c9d3472007856e7190d01e9fe7c6ad7cbc8237830e77376634b3731622eaf30d92e22a3886ff109279d9830dac727afb94a83ee6d8360cbdfa2cc0640',
      'hex',
    );
    const salt = Buffer.from('NaCl').toString('base64');
    const stored = `scrypt$1024$8$16$${salt}$${key.toString('base64')}`;
    expect(await verifyPassword('password', stored)).toBe(true);
    expect(await verifyPassword('Password', stored)).toBe(false);
  });

  it('checks unknown emails against a hash of the same cost that nothing matches', async () => {
    const cost = (hash: string) => hash.split('$').slice(0, 4);
    const lengths = (hash: string) => hash.split('$').map((part) => part.length);
    const real = await hashPassword('tomato123');
    expect(cost(DUMMY_PASSWORD_HASH)).toEqual(cost(real));
    expect(lengths(DUMMY_PASSWORD_HASH)).toEqual(lengths(real));
    expect(await verifyPassword('', DUMMY_PASSWORD_HASH)).toBe(false);
  });
});
