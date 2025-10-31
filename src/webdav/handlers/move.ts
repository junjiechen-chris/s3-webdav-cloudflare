import { AwsClient } from 'aws4fetch';
import { Env } from '../../config/types';
import { getS3Url } from '../../s3/client';
import { makeResourcePath } from '../../security/validation';
import { handleCopy } from './copy';
import { handleDelete } from './delete';
import { invalidateCache, getParentPath } from '../../cache/propfind';

export async function handleMove(request: Request, aws: AwsClient, env: Env, bucket: string): Promise<Response> {
    let resourcePath = makeResourcePath(request);
    let overwrite = request.headers.get('Overwrite') !== 'F';
    let destinationHeader = request.headers.get('Destination');
    if (destinationHeader === null) {
        return new Response('Bad Request', { status: 400 });
    }
    let destination = new URL(destinationHeader).pathname;
    if (destination.startsWith('/')) {
        destination = destination.slice(1);
    }

    if (resourcePath === destination) {
        return new Response('Bad Request', { status: 400 });
    }

    let destinationParent = destination.split('/').slice(0, -1).join('/');
    if (destinationParent !== '') {
        destinationParent += '/';
        try {
            const parentUrl = getS3Url(env, bucket, destinationParent);
            const parentResponse = await aws.fetch(parentUrl, { method: 'HEAD' });
            
            if (parentResponse.status === 404) {
                return new Response('Conflict', { status: 409 });
            }
        } catch (error: any) {
            return new Response('Conflict', { status: 409 });
        }
    }

    let destinationExists = false;
    try {
        const destUrl = getS3Url(env, bucket, destination);
        const destResponse = await aws.fetch(destUrl, { method: 'HEAD' });
        
        if (destResponse.ok) {
            destinationExists = true;
            if (!overwrite) {
                return new Response('Precondition Failed', { status: 412 });
            }
            await handleDelete(new Request(new URL(destinationHeader, request.url)), aws, env, bucket);
        }
    } catch (error: any) {
        // Destination doesn't exist
    }

    try {
        const sourceUrl = getS3Url(env, bucket, resourcePath);
        const sourceResponse = await aws.fetch(sourceUrl, { method: 'HEAD' });

        if (sourceResponse.status === 404) {
             if (!resourcePath.endsWith('/')) {
                 const headUrlFolder = getS3Url(env, bucket, resourcePath + '/');
                 const headResponseFolder = await aws.fetch(headUrlFolder, { method: 'HEAD' });
                 if (headResponseFolder.status === 404) {
                    return new Response('Not Found', { status: 404 });
                 }
                 resourcePath += '/';
            } else {
                return new Response('Not Found', { status: 404 });
            }
        }

        const sourceCopyRequestUrl = new URL(request.url);
        sourceCopyRequestUrl.pathname = '/' + resourcePath;
        
        const copyRequest = new Request(sourceCopyRequestUrl, {
            method: 'COPY',
            headers: {
                'Destination': destinationHeader,
                'Overwrite': 'T',
            }
        });
        const copyResponse = await handleCopy(copyRequest, aws, env, bucket);
        
        if (!copyResponse.ok) {
             return new Response(`MOVE failed during copy: ${await copyResponse.text()}`, { status: copyResponse.status });
        }

        const deleteRequest = new Request(sourceCopyRequestUrl, { method: 'DELETE' });
        const deleteResponse = await handleDelete(deleteRequest, aws, env, bucket);
        
        if (!deleteResponse.ok) {
            return new Response(`MOVE complete, but source delete failed: ${await deleteResponse.text()}`, { status: 207 });
        }

        // Additional invalidation for source parent (in case it's different from other invalidations)
        const sourceParent = getParentPath(resourcePath);
        const destParent = getParentPath(destination);
        if (sourceParent !== destParent) {
            await invalidateCache(env.PROPFIND_CACHE, bucket, [sourceParent, destParent]);
        }

        return new Response(destinationExists ? null : '', { 
            status: destinationExists ? 204 : 201 
        });

    } catch (error: any) {
        if (error.message.includes('404')) {
            return new Response('Not Found', { status: 404 });
        }
        throw error;
    }
}
