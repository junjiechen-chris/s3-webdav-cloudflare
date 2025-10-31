import { S3Object, DavProperties } from '../config/types';
import { escapeXml } from '../utils/xml';

export function fromS3Object(object: S3Object | null | undefined): DavProperties {
    if (object === null || object === undefined) {
        return {
            creationdate: new Date().toUTCString(),
            displayname: undefined,
            getcontentlanguage: undefined,
            getcontentlength: '0',
            getcontenttype: 'httpd/unix-directory',
            getetag: undefined,
            getlastmodified: new Date().toUTCString(),
            resourcetype: '<collection />',
        };
    }

    const isCollection = object.metadata?.resourcetype === '<collection />';

    return {
        creationdate: object.lastModified.toUTCString(),
        displayname: object.contentDisposition,
        getcontentlanguage: object.contentLanguage,
        getcontentlength: object.size.toString(),
        getcontenttype: isCollection ? 'httpd/unix-directory' : (object.contentType ?? 'application/octet-stream'),
        getetag: object.etag,
        getlastmodified: object.lastModified.toUTCString(),
        resourcetype: object.metadata?.resourcetype ?? '',
    };
}

export function generatePropfindResponse(object: S3Object | null, hrefPath: string): string {
    let props = fromS3Object(object);
    let href = hrefPath;
    
    if ((object === null || props.resourcetype === '<collection />') && !href.endsWith('/')) {
        href += '/';
    }
    
    if (object !== null && props.resourcetype !== '<collection />' && href.endsWith('/')) {
        href = href.slice(0, -1);
    }

    return `
    <D:response>
        <D:href>${href}</D:href>
        <D:propstat>
            <D:prop>
            ${Object.entries(props)
                .filter(([_, value]) => value !== undefined && value !== '')
                .map(([key, value]) => `<D:${key}>${escapeXml(value!)}</D:${key}>`)
                .join('\n\t\t\t\t')}
            </D:prop>
            <D:status>HTTP/1.1 200 OK</D:status>
        </D:propstat>
    </D:response>`;
}
