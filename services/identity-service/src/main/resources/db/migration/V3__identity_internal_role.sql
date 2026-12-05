-- Seed INTERNAL_SERVICE role for service-to-service authorization
INSERT INTO roles (id, code, name)
VALUES ('01930000-0000-7000-8000-000000000004', 'INTERNAL_SERVICE', 'Internal Service')
ON CONFLICT (code) DO NOTHING;
