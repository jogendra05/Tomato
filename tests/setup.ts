import { createLogger, setLogger } from '../src/shared/observability/logger.js';

setLogger(createLogger({ level: 'silent', name: 'tomato-test' }));
