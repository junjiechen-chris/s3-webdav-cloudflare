export function isAuthorized(authHeader: string, username: string, password: string): boolean {
    if (!authHeader) return false;

    try {
        const [type, credentials] = authHeader.split(' ');
        if (!type || type.toLowerCase() !== 'basic' || !credentials) return false;

        const decoded = atob(credentials);
        const sepIdx = decoded.indexOf(':');
        if (sepIdx === -1) return false;
        const user = decoded.slice(0, sepIdx);
        const pass = decoded.slice(sepIdx + 1);

        const encoder = new TextEncoder();
        const userBytes = encoder.encode(user);
        const passBytes = encoder.encode(pass);
        const expectedUserBytes = encoder.encode(username);
        const expectedPassBytes = encoder.encode(password);

        const timingSafeEqualBytes = (a: Uint8Array, b: Uint8Array): boolean => {
            if (a.length !== b.length) return false;
            let diff = 0;
            for (let i = 0; i < a.length; i++) {
                diff |= a[i] ^ b[i];
            }
            return diff === 0;
        };

        const subtle: any = (crypto as any)?.subtle;
        const safeEqual = (a: Uint8Array, b: Uint8Array): boolean => {
            if (a.length !== b.length) return false;
            if (subtle && typeof subtle.timingSafeEqual === 'function') {
                try {
                    return !!subtle.timingSafeEqual(a, b);
                } catch {
                    // Fall through to manual implementation
                }
            }
            return timingSafeEqualBytes(a, b);
        };

        const userMatch = safeEqual(userBytes, expectedUserBytes);
        const passMatch = safeEqual(passBytes, expectedPassBytes);

        return userMatch && passMatch;
    } catch (e) {
        console.error("Auth error", e);
        return false;
    }
}
