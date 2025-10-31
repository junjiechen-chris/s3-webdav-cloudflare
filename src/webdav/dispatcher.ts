import { AwsClient } from 'aws4fetch';
import { Env } from '../config/types';
import { SUPPORT_METHODS, DAV_CLASS } from './constants';
import { handleHead } from './handlers/head';
import { handleGet } from './handlers/get';
import { handlePut } from './handlers/put';
import { handleDelete } from './handlers/delete';
import { handleMkcol } from './handlers/mkcol';
import { handlePropfind } from './handlers/propfind';
import { handleProppatch } from './handlers/proppatch';
import { handleCopy } from './handlers/copy';
import { handleMove } from './handlers/move';

export async function dispatchHandler(
    request: Request,
    aws: AwsClient,
    env: Env,
    bucket: string
): Promise<Response> {
    switch (request.method) {
        case 'OPTIONS': {
            return new Response(null, {
                status: 204,
                headers: {
                    Allow: SUPPORT_METHODS.join(', '),
                    DAV: DAV_CLASS,
                    'MS-Author-Via': 'DAV',
                },
            });
        }
        case 'HEAD': {
            return await handleHead(request, aws, env, bucket);
        }
        case 'GET': {
            return await handleGet(request, aws, env, bucket);
        }
        case 'PUT': {
            return await handlePut(request, aws, env, bucket);
        }
        case 'DELETE': {
            return await handleDelete(request, aws, env, bucket);
        }
        case 'MKCOL': {
            return await handleMkcol(request, aws, env, bucket);
        }
        case 'PROPFIND': {
            return await handlePropfind(request, aws, env, bucket);
        }
        case 'PROPPATCH': {
            return await handleProppatch(request, aws, env, bucket);
        }
        case 'COPY': {
            return await handleCopy(request, aws, env, bucket);
        }
        case 'MOVE': {
            return await handleMove(request, aws, env, bucket);
        }
        default: {
            return new Response('Method Not Allowed', {
                status: 405,
                headers: {
                    Allow: SUPPORT_METHODS.join(', '),
                    DAV: DAV_CLASS,
                },
            });
        }
    }
}
