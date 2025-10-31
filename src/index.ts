import { AwsClient } from 'aws4fetch';
import { Env } from './config/types';
import { createS3Client } from './s3/client';
import { isAuthorized } from './security/auth';
import { dispatchHandler } from './webdav/dispatcher';
import { SUPPORT_METHODS, DAV_CLASS } from './webdav/constants';

async function handleRequest(request: Request, env: Env): Promise<Response> {
    // CORS origin validation
    const requestOrigin = request.headers.get('Origin');
    let allowedOrigin = '*';

    if (env.ALLOWED_ORIGINS) {
        const allowedOrigins = env.ALLOWED_ORIGINS.split(',').map(origin => origin.trim());
        if (requestOrigin && allowedOrigins.includes(requestOrigin)) {
            allowedOrigin = requestOrigin;
        } else if (requestOrigin) {
            return new Response('CORS Origin Not Allowed', { status: 403 });
        }
    }

    // Handle CORS preflight
    if (request.method === 'OPTIONS' && request.headers.has('Access-Control-Request-Method')) {
        const corsHeaders = {
            'Access-Control-Allow-Origin': allowedOrigin,
            'Access-Control-Allow-Methods': SUPPORT_METHODS.join(', '),
            'Access-Control-Allow-Headers': 'authorization, content-type, depth, overwrite, destination, range',
            'Access-Control-Expose-Headers': 'content-type, content-length, dav, etag, last-modified, location, date, content-range',
            'Access-Control-Allow-Credentials': 'true',
            'Access-Control-Max-Age': '86400',
            'DAV': DAV_CLASS,
            'MS-Author-Via': 'DAV',
        };
        return new Response(null, { status: 204, headers: corsHeaders });
    }

    // Authentication
    const authHeader = request.headers.get('Authorization');
    const isAuthValid = isAuthorized(authHeader ?? '', env.USERNAME, env.PASSWORD);

    if (!isAuthValid) {
        return new Response('Unauthorized', {
            status: 401,
            headers: {
                'WWW-Authenticate': 'Basic realm="webdav"',
            },
        });
    }

    // Dispatch to appropriate handler
    const aws = createS3Client(env);
    const bucket = env.S3_BUCKET;

    let response: Response;
    try {
        response = await dispatchHandler(request, aws, env, bucket);
    } catch (e: any) {
        console.error('Handler Error:', e);
        response = new Response(`Internal Server Error: ${e.message}`, { status: 500 });
    }

    // Clone response to make headers mutable
    response = new Response(response.body, response);

    // Set CORS headers
    response.headers.set('Access-Control-Allow-Origin', allowedOrigin);
    response.headers.set('Access-Control-Allow-Credentials', 'true');
    response.headers.set(
        'Access-Control-Expose-Headers',
        ['content-type', 'content-length', 'dav', 'etag', 'last-modified', 'location', 'date', 'content-range'].join(', ')
    );

    return response;
}

export default {
    async fetch(request: Request, env: Env, _ctx: ExecutionContext): Promise<Response> {
        return handleRequest(request, env);
    },
};
