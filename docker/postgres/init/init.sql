-- Удаляем таблицу если существует
DROP TABLE IF EXISTS public.transaction CASCADE;

-- Создаем таблицу transaction
CREATE TABLE public.transaction (
                                    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                                    amount DECIMAL(19,2) NOT NULL,
                                    currency VARCHAR(3) NOT NULL,
                                    user_id BIGINT NOT NULL,
                                    status VARCHAR(20) NOT NULL DEFAULT 'NEW',
                                    timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                                    CONSTRAINT check_amount_positive CHECK (amount > 0),
                                    CONSTRAINT check_currency_length CHECK (char_length(currency) = 3),
                                    CONSTRAINT check_status CHECK (status IN ('NEW', 'SUSPICIOUS', 'CONFIRMED'))
);

-- Индексы
CREATE INDEX idx_transaction_user_id ON public.transaction(user_id);
CREATE INDEX idx_transaction_status ON public.transaction(status);
CREATE INDEX idx_transaction_timestamp ON public.transaction(timestamp);

-- Комментарии к таблице и колонкам
COMMENT ON TABLE public.transaction IS 'Таблица транзакций для обнаружения мошенничества';
COMMENT ON COLUMN public.transaction.id IS 'Уникальный идентификатор транзакции (UUID)';
COMMENT ON COLUMN public.transaction.amount IS 'Сумма транзакции';
COMMENT ON COLUMN public.transaction.currency IS 'Валюта транзакции (ISO 4217, 3 символа)';
COMMENT ON COLUMN public.transaction.user_id IS 'Идентификатор пользователя';
COMMENT ON COLUMN public.transaction.status IS 'Статус транзакции: NEW, SUSPICIOUS, CONFIRMED';
COMMENT ON COLUMN public.transaction.timestamp IS 'Время создания транзакции';

-- Предоставляем права пользователю debezium
GRANT SELECT, INSERT, UPDATE, DELETE ON public.transaction TO debezium;