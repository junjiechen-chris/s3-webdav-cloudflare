export function makeResourcePath(request: Request): string {
    let path = new URL(request.url).pathname;
    
    // Remove leading slash for S3 key
    if (path.startsWith('/')) {
        path = path.slice(1);
    }
    
    // Security: Prevent directory traversal
    if (path.includes('../') || path.includes('..\\')) {
        throw new Error('Invalid path: directory traversal not allowed');
    }
    
    // Security: Prevent null bytes
    if (path.includes('\0')) {
        throw new Error('Invalid path: null bytes not allowed');
    }
    
    // Security: Validate allowed characters (S3 compatible)
    const validPathRegex = /^[a-zA-Z0-9\/_\-\.!*'()]*$/;
    if (!validPathRegex.test(path)) {
        throw new Error('Invalid path: contains forbidden characters');
    }
    
    return path;
}

export function sanitizeError(error: any, includeDetails: boolean = false): string {
    if (includeDetails) {
        console.error('Error details:', error);
    }
    
    if (error.message?.includes('404')) return 'Not Found';
    if (error.message?.includes('403')) return 'Forbidden';
    if (error.message?.includes('Invalid path')) return error.message;
    
    return 'An error occurred';
}
