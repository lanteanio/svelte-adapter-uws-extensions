/** Use the URL checks and transport helpers provided by the active adapter. */
export * from '#adapter/safe-url';

type Policy = typeof import('#adapter/safe-url');
type TransportHelper<Name extends string> = Name extends keyof Policy ? Policy[Name] : never;
/** Only available when the selected adapter supports DNS pinning. */
export declare const createPinnedLookup: TransportHelper<'createPinnedLookup'>;
/** Only available when the selected adapter supports redirect validation. */
export declare const validateRedirectHop: TransportHelper<'validateRedirectHop'>;
