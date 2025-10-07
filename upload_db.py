#!/usr/bin/env python3
"""
Generic Database Loader for JSON data
Flexible script to upload any JSON data to MongoDB with command line options
"""

import json
import logging
import sys
import argparse
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Any, Optional

from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, DuplicateKeyError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class GenericDBLoader:
    """Generic loader for JSON data into MongoDB"""
    
    def __init__(self, 
                 mongo_url: str = 'mongodb://localhost:27017/',
                 db_name: str = 'test_db',
                 collection_name: str = 'data'):
        """
        Initialize the database loader
        
        Args:
            mongo_url: MongoDB connection URL
            db_name: Database name
            collection_name: Collection name
        """
        self.mongo_url = mongo_url
        self.db_name = db_name
        self.collection_name = collection_name
        self.client = None
        self.db = None
        self.collection = None
    
    def connect(self) -> bool:
        """
        Connect to MongoDB
        
        Returns:
            bool: True if connection successful, False otherwise
        """
        try:
            self.client = MongoClient(self.mongo_url, serverSelectionTimeoutMS=5000)
            # Test the connection
            self.client.server_info()
            self.db = self.client[self.db_name]
            self.collection = self.db[self.collection_name]
            logger.info(f"✅ Connected to MongoDB at {self.mongo_url}")
            logger.info(f"📍 Database: {self.db_name}, Collection: {self.collection_name}")
            return True
        except ConnectionFailure as e:
            logger.error(f"❌ Failed to connect to MongoDB: {e}")
            return False
        except Exception as e:
            logger.error(f"❌ Unexpected error connecting to MongoDB: {e}")
            return False
    
    def disconnect(self):
        """Close MongoDB connection"""
        if self.client:
            self.client.close()
            logger.info("🔌 Disconnected from MongoDB")
    
    def load_json_data(self, json_file_path: str) -> Dict[str, Any]:
        """
        Load data from JSON file
        
        Args:
            json_file_path: Path to the JSON file
            
        Returns:
            Dict containing the loaded data
            
        Raises:
            FileNotFoundError: If JSON file doesn't exist
            json.JSONDecodeError: If JSON is malformed
        """
        file_path = Path(json_file_path)
        
        if not file_path.exists():
            raise FileNotFoundError(f"JSON file not found: {json_file_path}")
        
        logger.info(f"📖 Loading data from {json_file_path}")
        
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                data = json.load(f)
            
            logger.info(f"✅ Successfully loaded JSON data")
            return data
            
        except json.JSONDecodeError as e:
            logger.error(f"❌ Invalid JSON format: {e}")
            raise
        except Exception as e:
            logger.error(f"❌ Error loading JSON file: {e}")
            raise
    
    def detect_data_structure(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Analyze the JSON structure to determine how to process it
        
        Args:
            data: Loaded JSON data
            
        Returns:
            Dict with analysis results
        """
        analysis = {
            'data_type': 'unknown',
            'items': [],
            'total_items': 0,
            'has_metadata': False,
            'id_field': None
        }
        
        # Check for common patterns
        if isinstance(data, list):
            # Direct list of items
            analysis['data_type'] = 'list'
            analysis['items'] = data
            analysis['total_items'] = len(data)
        elif isinstance(data, dict):
            # Object with possible items array
            possible_arrays = ['restaurants', 'airlines', 'requests', 'bookings', 'items', 'data']
            for key in possible_arrays:
                if key in data and isinstance(data[key], list):
                    analysis['data_type'] = f'object_with_{key}'
                    analysis['items'] = data[key]
                    analysis['total_items'] = len(data[key])
                    break
            
            # Check for metadata
            if 'metadata' in data:
                analysis['has_metadata'] = True
            
            # If no array found, treat whole object as single item
            if analysis['total_items'] == 0:
                analysis['data_type'] = 'single_object'
                analysis['items'] = [data]
                analysis['total_items'] = 1
        
        # Try to detect ID field
        if analysis['items']:
            first_item = analysis['items'][0]
            if isinstance(first_item, dict):
                possible_id_fields = ['_id', 'id', 'request_id', 'reservation_id', 'booking_id']
                for id_field in possible_id_fields:
                    if id_field in first_item:
                        analysis['id_field'] = id_field
                        break
        
        logger.info(f"📊 Data analysis: {analysis['data_type']}, {analysis['total_items']} items")
        if analysis['id_field']:
            logger.info(f"🔑 Detected ID field: {analysis['id_field']}")
        
        return analysis
    
    def prepare_item_for_db(self, item: Dict[str, Any], id_field: Optional[str] = None) -> Dict[str, Any]:
        """
        Prepare an item for database insertion
        
        Args:
            item: Raw item data
            id_field: Field to use as MongoDB _id
            
        Returns:
            Dict: Prepared item data with timestamps
        """
        # Create a copy to avoid modifying original
        prepared = item.copy()
        
        # Handle _id field
        if id_field and id_field in prepared and id_field != '_id':
            # Use the detected ID field as MongoDB _id
            prepared['_id'] = prepared[id_field]
            # Optionally remove the original field to avoid duplication
            # del prepared[id_field]
        elif '_id' not in prepared:
            # Generate a simple _id if none exists
            import uuid
            prepared['_id'] = str(uuid.uuid4())
        
        # Add timestamps
        now = datetime.utcnow()
        prepared['updated_at'] = now
        
        # Add created_at only if it doesn't exist (for new documents)
        if 'created_at' not in prepared:
            prepared['created_at'] = now
        
        return prepared
    
    def upsert_items(self, items: List[Dict[str, Any]], 
                    id_field: Optional[str] = None,
                    update_existing: bool = True) -> Dict[str, int]:
        """
        Insert or update items in the database
        
        Args:
            items: List of item data
            id_field: Field to use as MongoDB _id
            update_existing: Whether to update existing documents
            
        Returns:
            Dict with counts of inserted, updated, and failed operations
        """
        if self.collection is None:
            raise RuntimeError("Not connected to database. Call connect() first.")
        
        results = {
            'inserted': 0,
            'updated': 0,
            'failed': 0,
            'skipped': 0
        }
        
        logger.info(f"📊 Processing {len(items)} items...")
        
        for i, item in enumerate(items):
            try:
                # Validate basic structure
                if not isinstance(item, dict):
                    logger.warning(f"⚠️ Item {i} is not a dictionary, skipping")
                    results['failed'] += 1
                    continue
                
                # Prepare data
                prepared_data = self.prepare_item_for_db(item, id_field)
                item_id = prepared_data['_id']
                
                if update_existing:
                    # Use upsert to insert or update
                    # Preserve created_at for existing documents
                    update_data = {
                        '$set': {k: v for k, v in prepared_data.items() if k != 'created_at'},
                        '$setOnInsert': {'created_at': prepared_data['created_at']}
                    }
                    
                    result = self.collection.update_one(
                        {'_id': item_id},
                        update_data,
                        upsert=True
                    )
                    
                    if result.upserted_id:
                        results['inserted'] += 1
                        logger.info(f"➕ Inserted: {item_id}")
                    else:
                        results['updated'] += 1
                        logger.info(f"📝 Updated: {item_id}")
                else:
                    # Only insert if doesn't exist
                    existing = self.collection.find_one({'_id': item_id})
                    if existing:
                        results['skipped'] += 1
                        logger.info(f"⏭️ Skipped (exists): {item_id}")
                    else:
                        self.collection.insert_one(prepared_data)
                        results['inserted'] += 1
                        logger.info(f"➕ Inserted: {item_id}")
                        
            except DuplicateKeyError:
                logger.warning(f"⚠️ Duplicate key for item {i}")
                results['failed'] += 1
            except Exception as e:
                logger.error(f"❌ Error processing item {i}: {e}")
                results['failed'] += 1
        
        return results
    
    def create_basic_indexes(self, analysis: Dict[str, Any]):
        """Create basic database indexes"""
        if self.collection is None:
            raise RuntimeError("Not connected to database. Call connect() first.")
        
        logger.info("🔍 Creating basic indexes...")
        
        # Always create index on _id (MongoDB creates this automatically, but good to be explicit)
        
        # Create indexes based on detected fields
        if analysis['items']:
            first_item = analysis['items'][0]
            if isinstance(first_item, dict):
                # Common fields to index
                indexable_fields = ['status', 'type', 'category', 'date', 'timestamp', 'location', 'intent']
                
                for field in indexable_fields:
                    if field in first_item:
                        try:
                            self.collection.create_index(field)
                            logger.info(f"✅ Created index on '{field}'")
                        except Exception as e:
                            logger.warning(f"⚠️ Failed to create index on '{field}': {e}")
    
    def get_collection_stats(self) -> Dict[str, Any]:
        """Get basic collection statistics"""
        if self.collection is None:
            raise RuntimeError("Not connected to database. Call connect() first.")
        
        stats = {}
        stats['total_documents'] = self.collection.count_documents({})
        
        # Get sample document
        sample = self.collection.find_one()
        stats['sample_document'] = sample
        
        # Get all indexes
        stats['indexes'] = list(self.collection.list_indexes())
        
        return stats
    
    def print_summary(self, stats: Dict[str, Any], analysis: Dict[str, Any]):
        """Print a formatted summary"""
        print("\n" + "="*60)
        print("📊 DATABASE UPLOAD SUMMARY")
        print("="*60)
        
        print(f"\n🗃️ Database: {self.db_name}")
        print(f"📋 Collection: {self.collection_name}")
        print(f"📊 Total Documents: {stats['total_documents']}")
        print(f"🔍 Data Type: {analysis['data_type']}")
        
        if analysis['id_field']:
            print(f"🔑 ID Field: {analysis['id_field']}")
        
        if stats['sample_document']:
            print(f"\n📄 Sample Document Structure:")
            sample = stats['sample_document']
            for key in list(sample.keys())[:10]:  # Show first 10 keys
                value_type = type(sample[key]).__name__
                print(f"  {key}: {value_type}")
            if len(sample.keys()) > 10:
                print(f"  ... and {len(sample.keys()) - 10} more fields")
        
        print("\n" + "="*60)


def main():
    """Main function with command line argument parsing"""
    parser = argparse.ArgumentParser(
        description='Upload JSON data to MongoDB',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python upload_db.py --upload restaurants.json --db_name restaurant_db
  python upload_db.py --upload requests.json --db_name change_requests --collection requests
  python upload_db.py --upload data.json --db_name my_db --no-update
        """
    )
    
    parser.add_argument(
        '--upload', 
        required=True,
        help='JSON file to upload'
    )
    
    parser.add_argument(
        '--db_name',
        default='test_db',
        help='MongoDB database name (default: test_db)'
    )
    
    parser.add_argument(
        '--collection',
        default='data',
        help='MongoDB collection name (default: data)'
    )
    
    parser.add_argument(
        '--mongo_url',
        default='mongodb://localhost:27017/',
        help='MongoDB connection URL (default: mongodb://localhost:27017/)'
    )
    
    parser.add_argument(
        '--no-update',
        action='store_true',
        help='Only insert new documents, do not update existing ones'
    )
    
    parser.add_argument(
        '--no-prompt',
        action='store_true',
        help='Skip interactive prompts'
    )
    
    args = parser.parse_args()
    
    # Initialize loader
    loader = GenericDBLoader(args.mongo_url, args.db_name, args.collection)
    
    try:
        # Connect to database
        if not loader.connect():
            sys.exit(1)
        
        # Load JSON data
        try:
            data = loader.load_json_data(args.upload)
        except (FileNotFoundError, json.JSONDecodeError, ValueError) as e:
            logger.error(f"❌ Failed to load JSON data: {e}")
            sys.exit(1)
        
        # Analyze data structure
        analysis = loader.detect_data_structure(data)
        
        if analysis['total_items'] == 0:
            logger.error("❌ No items found in JSON data")
            sys.exit(1)
        
        # Show metadata if available
        if analysis['has_metadata'] and 'metadata' in data:
            metadata = data['metadata']
            logger.info(f"📋 Metadata found: {metadata.get('description', 'No description')}")
            if 'version' in metadata:
                logger.info(f"📅 Data version: {metadata['version']}")
        
        # Ask user about updating existing records (unless --no-prompt)
        update_existing = not args.no_update
        if not args.no_prompt and not args.no_update:
            try:
                user_input = input(f"\n🤔 Update existing documents if they exist? (Y/n): ").strip().lower()
                update_existing = user_input not in ['n', 'no']
            except KeyboardInterrupt:
                print("\n👋 Operation cancelled by user")
                sys.exit(0)
        
        print(f"\n🚀 Starting upload...")
        print(f"📁 File: {args.upload}")
        print(f"🗃️ Database: {args.db_name}")
        print(f"📋 Collection: {args.collection}")
        print(f"📊 Items to process: {analysis['total_items']}")
        print(f"🔄 Mode: {'Update existing' if update_existing else 'Insert new only'}")
        
        # Upload items
        results = loader.upsert_items(
            analysis['items'], 
            analysis['id_field'], 
            update_existing
        )
        
        # Create indexes
        loader.create_basic_indexes(analysis)
        
        # Show results
        print(f"\n✅ UPLOAD COMPLETED")
        print(f"📊 Results:")
        print(f"  ➕ Inserted: {results['inserted']}")
        print(f"  📝 Updated: {results['updated']}")
        print(f"  ⏭️ Skipped: {results['skipped']}")
        print(f"  ❌ Failed: {results['failed']}")
        
        if results['failed'] > 0:
            logger.warning(f"⚠️ {results['failed']} operations failed. Check logs above.")
        
        # Get and display statistics
        stats = loader.get_collection_stats()
        loader.print_summary(stats, analysis)
        
    except KeyboardInterrupt:
        print("\n👋 Operation cancelled by user")
    except Exception as e:
        logger.error(f"❌ Unexpected error: {e}")
        sys.exit(1)
    finally:
        loader.disconnect()


if __name__ == "__main__":
    main()