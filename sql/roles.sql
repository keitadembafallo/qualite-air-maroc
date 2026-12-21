-- Droits du rôle du tableau de bord : lecture seule.
-- {role} et {db} sont remplacés par load_to_postgres.py (le rôle et son mot de passe viennent du .env).
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT CONNECT ON DATABASE {db} TO {role};
GRANT USAGE ON SCHEMA public TO {role};
GRANT SELECT ON ALL TABLES IN SCHEMA public TO {role};
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO {role};
-- Même une requête d'écriture qui passerait les droits serait refusée : transactions en lecture seule.
ALTER ROLE {role} SET default_transaction_read_only = on;
