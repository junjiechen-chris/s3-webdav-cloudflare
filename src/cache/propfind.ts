/**
 * PROPFIND Cache Module
 * Handles caching of directory listings in KV with 60s TTL
 * Only caches directories with 50+ files to optimize storage
 */

const CACHE_TTL = 60; // seconds
const FILE_THRESHOLD = 50; // Only cache if directory has 50+ files

export interface CacheEntry {
    xml: string;
    count: number;
    timestamp: number;
}

/**
 * Generate a cache key for a PROPFIND request
 */
export function getCacheKey(bucket: string, resourcePath: string, depth: string): string {
    // Normalize depth to standard values
    const normalizedDepth = depth === 'infinity' ? 'inf' : depth === '1' ? '1' : '0';
    return `propfind:${bucket}:${resourcePath}:${normalizedDepth}`;
}

/**
 * Retrieve cached PROPFIND response from KV
 */
export async function getCachedResponse(
    kv: KVNamespace,
    key: string
): Promise<CacheEntry | null> {
    try {
        const cached = await kv.get(key, 'json');
        if (!cached) {
            return null;
        }
        return cached as CacheEntry;
    } catch (error) {
        // Silently fail on cache read errors
        console.error(`Cache read error for key ${key}:`, error);
        return null;
    }
}

/**
 * Store PROPFIND response in KV cache
 * Only caches if item count >= FILE_THRESHOLD
 */
export async function setCachedResponse(
    kv: KVNamespace,
    key: string,
    xml: string,
    itemCount: number
): Promise<boolean> {
    // Only cache directories with 50+ files
    if (itemCount < FILE_THRESHOLD) {
        return false;
    }

    try {
        const entry: CacheEntry = {
            xml,
            count: itemCount,
            timestamp: Date.now(),
        };

        await kv.put(key, JSON.stringify(entry), {
            expirationTtl: CACHE_TTL,
        });

        return true;
    } catch (error) {
        console.error(`Cache write error for key ${key}:`, error);
        return false;
    }
}

/**
 * Invalidate cache entries for a given path and related paths
 * This should be called on mutations (PUT, DELETE, MOVE, COPY, MKCOL)
 */
export async function invalidateCache(
    kv: KVNamespace,
    bucket: string,
    paths: string[]
): Promise<void> {
    try {
        const keysToDelete: string[] = [];

        for (const path of paths) {
            // Invalidate all depth variants for this path
            keysToDelete.push(getCacheKey(bucket, path, '0'));
            keysToDelete.push(getCacheKey(bucket, path, '1'));
            keysToDelete.push(getCacheKey(bucket, path, 'infinity'));
        }

        // Delete all invalidated keys
        for (const key of keysToDelete) {
            await kv.delete(key);
        }
    } catch (error) {
        console.error('Cache invalidation error:', error);
        // Silently fail - don't break the application if cache invalidation fails
    }
}

/**
 * Get parent directory path for invalidation
 * e.g., "/documents/file.txt" -> "/documents/"
 */
export function getParentPath(resourcePath: string): string {
    if (!resourcePath || resourcePath === '/') {
        return '/';
    }

    // Remove trailing slash if present
    const normalized = resourcePath.endsWith('/') ? resourcePath.slice(0, -1) : resourcePath;

    // Get parent directory
    const lastSlashIndex = normalized.lastIndexOf('/');
    if (lastSlashIndex === -1) {
        return '/';
    }

    const parent = normalized.substring(0, lastSlashIndex + 1);
    return parent === '' ? '/' : parent;
}
