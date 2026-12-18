import { send } from './orchestrator';
import { reserve, submit } from './publish';

export const service$notification = { send, submit, reserve };

export type {
	NotificationChannel,
	NotificationInput,
	SendOpts,
	SendOutcome,
	SendSource,
} from '@schema/types';
