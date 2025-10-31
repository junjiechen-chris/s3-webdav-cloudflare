import { AwsClient } from 'aws4fetch';
import { Env, S3Object } from '../../config/types';
import { getS3Url } from '../../s3/client';
import { listAll } from '../../s3/listing';
import { DAV_CLASS } from '../constants';
import { makeResourcePath } from '../../security/validation';
import { generatePropfindResponse } from '../properties';
import { getCacheKey, getCachedResponse, setCachedResponse, getParentPath } from '../../cache/propfind';

export async function handlePropfind(request: Request, aws: AwsClient, env: Env, bucket: string): Promise<Response> {
    const requestUrl = new URL(request.url);
    let resourcePath = makeResourcePath(request);

    let isCollection: boolean;
    let page = `<?xml version="1.0" encoding="utf-8"?>
<D:multistatus xmlns:D="DAV:">`;

    if (resourcePath === '' || resourcePath.endsWith('/')) {
        if (resourcePath !== '') {
            try {
                const url = getS3Url(env, bucket, resourcePath);
                const response = await aws.fetch(url, { method: 'HEAD' });
                if (response.status === 404) {
                    return new Response('Not Found', { status: 404 });
                }
                const resourceType = response.headers.get('x-amz-meta-resourcetype');
                const contentLength = response.headers.get('Content-Length');
                if (resourceType !== '<collection />' && contentLength !== '0') {
                    return new Response('Not a collection', { status: 405 });
                }
            } catch (e) {
                return new Response('Not Found', { status: 404 });
            }
        }

        page += generatePropfindResponse(null, requestUrl.pathname);
        isCollection = true;
    } else {
        try {
            const url = getS3Url(env, bucket, resourcePath);
            const response = await aws.fetch(url, { method: 'HEAD' });

            if (response.status === 404) {
                return new Response('Not Found', { status: 404 });
            }
            
            if (!response.ok) {
                throw new Error(`S3 API error: ${response.status} ${response.statusText}`);
            }

            const object: S3Object = {
                key: resourcePath,
                size: parseInt(response.headers.get('Content-Length') || '0'),
                lastModified: new Date(response.headers.get('Last-Modified') || ''),
                etag: response.headers.get('ETag')?.replace(/"/g, '') || '',
                contentType: response.headers.get('Content-Type') || undefined,
                contentDisposition: response.headers.get('Content-Disposition') || undefined,
                contentLanguage: response.headers.get('Content-Language') || undefined,
                contentEncoding: response.headers.get('Content-Encoding') || undefined,
                cacheControl: response.headers.get('Cache-Control') || undefined,
                metadata: {
                    resourcetype: response.headers.get('x-amz-meta-resourcetype') || '',
                },
            };

            isCollection = object.metadata?.resourcetype === '<collection />';
            page += generatePropfindResponse(object, requestUrl.pathname);
        } catch (error: any) {
            if (error.message.includes('404')) {
                return new Response('Not Found', { status: 404 });
            }
            throw error;
        }
    }

    if (isCollection) {
        let depth = request.headers.get('Depth') ?? 'infinity';
        switch (depth) {
            case '0':
                break;
            case '1':
            case 'infinity':
                {
                    const isRecursive = depth === 'infinity';
                    const cacheKey = getCacheKey(bucket, resourcePath, depth);
                    
                    // Try to get from cache
                    const cached = await getCachedResponse(env.PROPFIND_CACHE, cacheKey);
                    if (cached) {
                        page += cached.xml;
                        page += '\n</D:multistatus>\n';
                        return new Response(page, {
                            status: 207,
                            headers: {
                                'Content-Type': 'application/xml; charset="utf-8"',
                                'DAV': DAV_CLASS,
                            },
                        });
                    }

                    let prefix = resourcePath;
                    if (prefix !== '' && !prefix.endsWith('/')) {
                        prefix += '/';
                    }
                    
                    let itemsXml = '';
                    let itemCount = 0;
                    
                    for await (let object of listAll(aws, env, bucket, prefix, isRecursive)) {
                        let href = new URL(request.url).pathname;
                        if (!href.endsWith('/')) {
                             href += '/';
                        }
                        let keyName = object.key.slice(prefix.length);
                        href += keyName;

                        itemsXml += generatePropfindResponse(object, href);
                        itemCount++;
                    }

                    page += itemsXml;

                    // Cache the response if directory has 50+ files
                    await setCachedResponse(env.PROPFIND_CACHE, cacheKey, itemsXml, itemCount);
                }
                break;
            default: {
                return new Response('Forbidden', { status: 403 });
            }
        }
    }

    page += '\n</D:multistatus>\n';
    return new Response(page, {
        status: 207,
        headers: {
            'Content-Type': 'application/xml; charset="utf-8"',
            'DAV': DAV_CLASS,
        },
    });
}
