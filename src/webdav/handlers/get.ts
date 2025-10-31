import { AwsClient } from 'aws4fetch';
import { Env } from '../../config/types';
import { getS3Url } from '../../s3/client';
import { listAll } from '../../s3/listing';
import { DAV_CLASS } from '../constants';
import { makeResourcePath } from '../../security/validation';

export async function handleGet(request: Request, aws: AwsClient, env: Env, bucket: string): Promise<Response> {
    let resourcePath = makeResourcePath(request);

    if (request.url.endsWith('/')) {
        let page = '';
        let prefix = resourcePath;
        
        if (resourcePath !== '' && resourcePath !== '/') {
            let parentPath = new URL(request.url).pathname.split('/').slice(0, -2).join('/') + '/';
            if (parentPath === '//') parentPath = '/';
            page += `<a href="${parentPath}">..</a><br>`;
        }

        for await (const object of listAll(aws, env, bucket, prefix)) {
            if (object.key === resourcePath) {
                continue;
            }
            let keyName = object.key.slice(prefix.length);
            let href = `${keyName}`;
            if (object.metadata?.resourcetype === '<collection />') {
                href += '/';
            }
            
            page += `<a href="${href}">${keyName}</a><br>`;
        }
        
        const pageSource = `<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1.0"><title>S3Storage</title><style>*{box-sizing:border-box;}body{padding:10px;font-family:'Segoe UI','Circular','Roboto','Lato','Helvetica Neue','Arial Rounded MT Bold','sans-serif';}a{display:inline-block;width:100%;color:#000;text-decoration:none;padding:5px 10px;cursor:pointer;border-radius:5px;}a:hover{background-color:#60C590;color:white;}a[href="../"]{background-color:#cbd5e1;}</style></head><body><h1>S3 Storage</h1><div>${page}</div></body></html>`;

        return new Response(pageSource, {
            status: 200,
            headers: { 'Content-Type': 'text/html; charset=utf-8' },
        });
    } else {
        try {
            const url = getS3Url(env, bucket, resourcePath);
            const headers: Record<string, string> = {};
            
            if (request.headers.get('Range')) {
                headers['Range'] = request.headers.get('Range')!;
            }

            const s3Request = new Request(url, {
                method: 'GET',
                headers: headers,
            });

            const response = await aws.fetch(s3Request);

            if (response.status === 404) {
                return new Response('Not Found', { status: 404 });
            }
            
            if (!response.ok) {
                throw new Error(`S3 API error: ${response.status} ${response.statusText}`);
            }

            const responseHeaders = new Headers();
            responseHeaders.set('Content-Type', response.headers.get('Content-Type') ?? 'application/octet-stream');
            responseHeaders.set('Content-Length', response.headers.get('Content-Length') ?? '0');
            if (response.headers.get('Content-Range')) responseHeaders.set('Content-Range', response.headers.get('Content-Range')!);
            if (response.headers.get('Content-Disposition')) responseHeaders.set('Content-Disposition', response.headers.get('Content-Disposition')!);
            if (response.headers.get('Content-Encoding')) responseHeaders.set('Content-Encoding', response.headers.get('Content-Encoding')!);
            if (response.headers.get('Content-Language')) responseHeaders.set('Content-Language', response.headers.get('Content-Language')!);
            if (response.headers.get('Cache-Control')) responseHeaders.set('Cache-Control', response.headers.get('Cache-Control')!);
            if (response.headers.get('Expires')) responseHeaders.set('Cache-Expiry', response.headers.get('Expires')!);
            if (response.headers.get('ETag')) responseHeaders.set('ETag', response.headers.get('ETag')!);
            if (response.headers.get('Last-Modified')) responseHeaders.set('Last-Modified', response.headers.get('Last-Modified')!);

            responseHeaders.set('DAV', DAV_CLASS);
            responseHeaders.set('MS-Author-Via', 'DAV');

            return new Response(response.body, {
                status: response.status,
                headers: responseHeaders,
            });
        } catch (error: any) {
            if (error.message.includes('404')) {
                return new Response('Not Found', { status: 404 });
            }
            throw error;
        }
    }
}
