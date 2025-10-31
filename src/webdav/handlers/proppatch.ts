import { AwsClient } from 'aws4fetch';
import { Env } from '../../config/types';
import { getS3Url } from '../../s3/client';
import { DAV_CLASS } from '../constants';
import { makeResourcePath } from '../../security/validation';
import { escapeXml } from '../../utils/xml';

export async function handleProppatch(request: Request, aws: AwsClient, env: Env, bucket: string): Promise<Response> {
    const resourcePath = makeResourcePath(request);

    try {
        const contentLength = parseInt(request.headers.get('Content-Length') || '0');
        const maxSize = parseInt(env.MAX_FILE_SIZE || '52428800');

        if (contentLength > maxSize) {
            return new Response('Payload Too Large: PROPPATCH not supported for large files', { 
                status: 413,
                headers: { 'X-Error-Detail': 'Use files under 50MB for metadata updates' }
            });
        }

        const headUrl = getS3Url(env, bucket, resourcePath);
        const headResponse = await aws.fetch(headUrl, { method: 'HEAD' });

        if (headResponse.status === 404) {
            return new Response('Not Found', { status: 404 });
        }

        const body = await request.text();

        const setRegex = /<D:set>.*?<D:prop>(.*?)<\/D:prop>.*?<\/D:set>/gs;
        const removeRegex = /<D:remove>.*?<D:prop>(.*?)<\/D:prop>.*?<\/D:remove>/gs;
        const propRegex = /<(.+?)\/?>(.*?)<\/.+?>/g;
        
        const setProperties: { [key: string]: string } = {};
        const removeProperties: string[] = [];

        let match;
        while ((match = setRegex.exec(body)) !== null) {
            let propMatch;
            let innerProp = match[1];
            while ((propMatch = propRegex.exec(innerProp)) !== null) {
                setProperties[propMatch[1].replace(/.*:/, '')] = propMatch[2];
            }
        }
        while ((match = removeRegex.exec(body)) !== null) {
            let propMatch;
            let innerProp = match[1];
            while ((propMatch = propRegex.exec(innerProp)) !== null) {
                removeProperties.push(propMatch[1].replace(/.*:/, ''));
            }
        }
        
        const getUrl = getS3Url(env, bucket, resourcePath);
        const getResponse = await aws.fetch(getUrl);

        if (!getResponse.ok) {
            return new Response('Not Found', { status: 404 });
        }

        const objectBody = await getResponse.arrayBuffer();

        const headers: Record<string, string> = {};
        
        if (headResponse.headers.get('Content-Type')) headers['Content-Type'] = headResponse.headers.get('Content-Type')!;
        if (headResponse.headers.get('Content-Disposition')) headers['Content-Disposition'] = headResponse.headers.get('Content-Disposition')!;
        if (headResponse.headers.get('Content-Language')) headers['Content-Language'] = headResponse.headers.get('Content-Language')!;
        if (headResponse.headers.get('Content-Encoding')) headers['Content-Encoding'] = headResponse.headers.get('Content-Encoding')!;
        if (headResponse.headers.get('Cache-Control')) headers['Cache-Control'] = headResponse.headers.get('Cache-Control')!;

        for (const [key, value] of headResponse.headers.entries()) {
            if (key.startsWith('x-amz-meta-')) {
                headers[key] = value;
            }
        }

        for (const propName in setProperties) {
            headers[`x-amz-meta-${propName}`] = setProperties[propName];
        }

        for (const propName of removeProperties) {
            delete headers[`x-amz-meta-${propName}`];
        }

        const putUrl = getS3Url(env, bucket, resourcePath);
        const putResponse = await aws.fetch(putUrl, {
            method: 'PUT',
            body: objectBody,
            headers,
        });

        if (!putResponse.ok) {
            throw new Error(`S3 API error: ${putResponse.status} ${putResponse.statusText}`);
        }

        let responseXML = '<?xml version="1.0" encoding="utf-8"?>\n<D:multistatus xmlns:D="DAV:">\n';
        const href = new URL(request.url).pathname;

        for (const propName in setProperties) {
            responseXML += `
    <D:response>
        <D:href>${href}</D:href>
        <D:propstat>
            <D:prop>
                <D:${propName} />
            </D:prop>
            <D:status>HTTP/1.1 200 OK</D:status>
        </D:propstat>
    </D:response>\n`;
        }

        for (const propName of removeProperties) {
             responseXML += `
    <D:response>
        <D:href>${href}</D:href>
        <D:propstat>
            <D:prop>
                <D:${propName} />
            </D:prop>
            <D:status>HTTP/1.1 200 OK</D:status>
        </D:propstat>
    </D:response>\n`;
        }

        responseXML += '</D:multistatus>';

        return new Response(responseXML, {
            status: 207,
            headers: {
                'Content-Type': 'application/xml; charset="utf-8"',
                'DAV': DAV_CLASS,
            },
        });
    } catch (error: any) {
        if (error.message.includes('404')) {
            return new Response('Not Found', { status: 404 });
        }
        throw error;
    }
}
