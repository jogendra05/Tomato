import { Prisma, type PrismaClient } from '@prisma/client';

export async function recordConsumerEvent(
  prisma: PrismaClient | Prisma.TransactionClient,
  consumerName: string,
  eventId: string,
): Promise<'recorded' | 'duplicate'> {
  try {
    await prisma.consumerInbox.create({
      data: { consumerName, eventId },
    });
    return 'recorded';
  } catch (error: unknown) {
    if (error instanceof Prisma.PrismaClientKnownRequestError && error.code === 'P2002') {
      return 'duplicate';
    }
    throw error;
  }
}

export async function processWithInbox<T>(
  prisma: PrismaClient,
  options: {
    consumerName: string;
    eventId: string;
    handler: (tx: Prisma.TransactionClient) => Promise<T>;
  },
): Promise<{ status: 'processed'; result: T } | { status: 'duplicate' }> {
  try {
    const result = await prisma.$transaction(async (tx) => {
      const recorded = await recordConsumerEvent(tx, options.consumerName, options.eventId);
      if (recorded === 'duplicate') {
        return { duplicate: true as const };
      }
      const handlerResult = await options.handler(tx);
      return { duplicate: false as const, handlerResult };
    });

    if (result.duplicate) {
      return { status: 'duplicate' };
    }
    return { status: 'processed', result: result.handlerResult };
  } catch (error: unknown) {
    if (error instanceof Prisma.PrismaClientKnownRequestError && error.code === 'P2002') {
      return { status: 'duplicate' };
    }
    throw error;
  }
}
