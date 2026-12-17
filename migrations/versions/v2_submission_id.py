"""Add the submission identifier to eva_submission and project_eva_submission."""

from alembic import op
import sqlalchemy as sa

revision = 'v2'
down_revision = 'v1'
branch_labels = None
depends_on = None


def upgrade():
    op.add_column('project_eva_submission', sa.Column('submission_id', sa.String(36), nullable=True))
    op.add_column('eva_submission', sa.Column('submission_id', sa.String(36), nullable=True))
