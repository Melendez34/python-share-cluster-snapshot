import boto3
import json
import time
import os
from datetime import datetime
from typing import Dict, List

rds = boto3.client('rds')
kms = boto3.client('kms')

# Configuración
TARGET_ACCOUNT_ID = os.environ.get('TARGET_ACCOUNT_ID')
CLUSTER_IDENTIFIER = os.environ.get('PROD_AURORA_CLUSTER_IDENTIFIER') # Cluster productivo

def lambda_handler(event, context):
    """
    Convierte un snapshot automático de Aurora a manual y lo comparte con otra cuenta.
    
    Event puede contener:
    - snapshot_identifier: ID específico del snapshot (opcional)
    - cluster_identifier: ID del cluster (opcional, usa variable por defecto)
    - target_account: Cuenta destino (opcional, usa variable por defecto)
    """
    
    try:
        # Obtener parámetros del event o usar defaults
        cluster_id = event.get('cluster_identifier', CLUSTER_IDENTIFIER)
        target_account = event.get('target_account', TARGET_ACCOUNT_ID)
        snapshot_id = event.get('snapshot_identifier')
        
        print(f"Iniciando proceso para cluster: {cluster_id}")
        print(f"Cuenta destino: {target_account}")
        
        # Paso 1: Obtener el snapshot automático más reciente o uno específico
        if snapshot_id:
            source_snapshot = get_snapshot_by_id(snapshot_id)
        else:
            source_snapshot = get_latest_automatic_snapshot(cluster_id)
        
        if not source_snapshot:
            raise Exception("No se encontró ningún snapshot automático")
        
        source_snapshot_id = source_snapshot['DBClusterSnapshotIdentifier']
        kms_key_id = source_snapshot.get('KmsKeyId')
        
        print(f"Snapshot fuente encontrado: {source_snapshot_id}")
        print(f"KMS Key ID: {kms_key_id}")
        
        # Paso 2: Crear snapshot manual desde el automático
        manual_snapshot_id = create_manual_snapshot(source_snapshot_id, cluster_id)
        print(f"Snapshot manual creado: {manual_snapshot_id}")
        
        # Paso 3: Esperar a que el snapshot esté disponible
        wait_for_snapshot_available(manual_snapshot_id)
        print(f"Snapshot manual disponible: {manual_snapshot_id}")
        
        # Paso 4: Compartir la clave KMS con la cuenta destino
        if kms_key_id:
            share_kms_key(kms_key_id, target_account)
            print(f"Clave KMS compartida con cuenta: {target_account}")
        
        # Paso 5: Compartir el snapshot con la cuenta destino
        share_snapshot(manual_snapshot_id, target_account)
        print(f"Snapshot compartido con cuenta: {target_account}")
        
        # Paso 6: Obtener información para la cuenta destino
        snapshot_info = get_snapshot_info(manual_snapshot_id)
        
        return {
            'statusCode': 200,
            'body': json.dumps({
                'message': 'Snapshot compartido exitosamente',
                'source_snapshot': source_snapshot_id,
                'manual_snapshot': manual_snapshot_id,
                'kms_key_id': kms_key_id,
                'target_account': target_account,
                'snapshot_arn': snapshot_info['DBClusterSnapshotArn'],
                'next_steps': {
                    'step1': f'En la cuenta {target_account}, copiar el snapshot a su cuenta',
                    'step2': 'Restaurar Aurora Serverless desde el snapshot copiado',
                    'copy_command': f'aws rds copy-db-cluster-snapshot --source-db-cluster-snapshot-identifier {snapshot_info["DBClusterSnapshotArn"]} --target-db-cluster-snapshot-identifier {manual_snapshot_id}-copy --kms-key-id <tu-kms-key-en-cuenta-destino>'
                }
            }, indent=2)
        }
        
    except Exception as e:
        print(f"Error: {str(e)}")
        return {
            'statusCode': 500,
            'body': json.dumps({
                'error': str(e)
            })
        }


def get_latest_automatic_snapshot(cluster_id: str) -> Dict:
    """Obtiene el snapshot automático más reciente de tipo 'automated'"""
    try:
        response = rds.describe_db_cluster_snapshots(
            DBClusterIdentifier=cluster_id,
            SnapshotType='automated',
            MaxRecords=100
        )
        
        snapshots = response.get('DBClusterSnapshots', [])
        
        if not snapshots:
            return None
        
        # Ordenar por fecha de creación (más reciente primero)
        snapshots.sort(key=lambda x: x['SnapshotCreateTime'], reverse=True)
        
        return snapshots[0]
        
    except Exception as e:
        print(f"Error al obtener snapshot automático: {str(e)}")
        raise


def get_snapshot_by_id(snapshot_id: str) -> Dict:
    """Obtiene un snapshot específico por su ID"""
    try:
        response = rds.describe_db_cluster_snapshots(
            DBClusterSnapshotIdentifier=snapshot_id
        )
        
        snapshots = response.get('DBClusterSnapshots', [])
        
        if not snapshots:
            return None
            
        return snapshots[0]
        
    except Exception as e:
        print(f"Error al obtener snapshot: {str(e)}")
        raise


def create_manual_snapshot(source_snapshot_id: str, cluster_id: str) -> str:
    """Crea un snapshot manual copiando uno automático"""
    timestamp = datetime.now().strftime('%Y%m%d-%H%M%S')
    manual_snapshot_id = f"{cluster_id}-manual-{timestamp}"
    
    try:
        response = rds.copy_db_cluster_snapshot(
            SourceDBClusterSnapshotIdentifier=source_snapshot_id,
            TargetDBClusterSnapshotIdentifier=manual_snapshot_id,
            CopyTags=True
        )
        
        return manual_snapshot_id
        
    except Exception as e:
        print(f"Error al crear snapshot manual: {str(e)}")
        raise


def wait_for_snapshot_available(snapshot_id: str, max_attempts: int = 60):
    """Espera a que el snapshot esté disponible"""
    attempts = 0
    
    while attempts < max_attempts:
        try:
            response = rds.describe_db_cluster_snapshots(
                DBClusterSnapshotIdentifier=snapshot_id
            )
            
            status = response['DBClusterSnapshots'][0]['Status']
            print(f"Estado del snapshot: {status} (intento {attempts + 1}/{max_attempts})")
            
            if status == 'available':
                return True
            
            if status in ['failed', 'deleted']:
                raise Exception(f"Snapshot en estado: {status}")
            
            time.sleep(30)  # Esperar 30 segundos
            attempts += 1
            
        except Exception as e:
            print(f"Error al verificar estado del snapshot: {str(e)}")
            raise
    
    raise Exception(f"Timeout esperando que el snapshot esté disponible")


def share_kms_key(kms_key_id: str, target_account: str):
    """Comparte la clave KMS con la cuenta destino"""
    try:
        # Obtener la política actual de la clave
        try:
            response = kms.get_key_policy(
                KeyId=kms_key_id,
                PolicyName='default'
            )
            policy = json.loads(response['Policy'])
        except:
            # Si no existe política, crear una básica
            policy = {
                "Version": "2012-10-17",
                "Statement": []
            }
        
        # Agregar statement para la cuenta destino
        new_statement = {
            "Sid": f"Allow-Account-{target_account}",
            "Effect": "Allow",
            "Principal": {
                "AWS": f"arn:aws:iam::{target_account}:root"
            },
            "Action": [
                "kms:Decrypt",
                "kms:CreateGrant",
                "kms:DescribeKey"
            ],
            "Resource": "*"
        }
        
        # Verificar si ya existe un statement similar
        statement_exists = False
        for stmt in policy['Statement']:
            if stmt.get('Sid') == new_statement['Sid']:
                statement_exists = True
                break
        
        if not statement_exists:
            policy['Statement'].append(new_statement)
            
            # Aplicar la política actualizada
            kms.put_key_policy(
                KeyId=kms_key_id,
                PolicyName='default',
                Policy=json.dumps(policy)
            )
            print(f"Política KMS actualizada para cuenta {target_account}")
        else:
            print(f"La cuenta {target_account} ya tiene acceso a la clave KMS")
            
    except Exception as e:
        print(f"Error al compartir clave KMS: {str(e)}")
        raise


def share_snapshot(snapshot_id: str, target_account: str):
    """Comparte el snapshot con la cuenta destino"""
    try:
        response = rds.modify_db_cluster_snapshot_attribute(
            DBClusterSnapshotIdentifier=snapshot_id,
            AttributeName='restore',
            ValuesToAdd=[target_account]
        )
        
        print(f"Snapshot compartido exitosamente con {target_account}")
        
    except Exception as e:
        print(f"Error al compartir snapshot: {str(e)}")
        raise


def get_snapshot_info(snapshot_id: str) -> Dict:
    """Obtiene información detallada del snapshot"""
    try:
        response = rds.describe_db_cluster_snapshots(
            DBClusterSnapshotIdentifier=snapshot_id
        )
        
        return response['DBClusterSnapshots'][0]
        
    except Exception as e:
        print(f"Error al obtener información del snapshot: {str(e)}")
        raise