#!/usr/bin/env python3
"""
MongoDB Oplog Diff Array Stripper

This script processes oplog documents and recursively strips out array elements
below the 'diff' field, replacing them with simple strings indicating the
number of elements that were in the array.

Usage:
    python strip_diff_arrays.py [--dry-run] [--database DB] [--collection COLL]

Options:
    --dry-run        Show what would be changed without modifying the database
    --database DB    Database name (default: local)  
    --collection COLL Collection name (default: oplog.oplog)
    --limit N        Limit number of documents to process (default: no limit)
    --verbose        Show detailed processing information
"""

import argparse
from pymongo import MongoClient
import logging
from typing import Any, Dict, List, Union

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def count_nested_elements(obj: Any, in_diff_context: bool = False) -> int:
    """
    Recursively count all nested elements within diff fields.
    
    Args:
        obj: The object to count (dict, list, or primitive)
        in_diff_context: Whether we're currently within a diff field context
        
    Returns:
        Total count of nested elements in diff context
    """
    total = 0
    
    if isinstance(obj, dict):
        for key, value in obj.items():
            # Check if we're entering a diff context
            is_diff_field = (key == "diff")
            new_context = in_diff_context or is_diff_field
            
            if new_context:
                total += 1  # Count the field itself when in diff context
            
            total += count_nested_elements(value, new_context)
    
    elif isinstance(obj, list):
        if in_diff_context:
            total += len(obj)  # Count all array elements
            for item in obj:
                total += count_nested_elements(item, in_diff_context)
        else:
            for item in obj:
                total += count_nested_elements(item, in_diff_context)
    
    # Primitive values don't add to the count (already counted as field)
    return total


def count_and_strip_arrays(obj: Any, in_diff_context: bool = False) -> Any:
    """
    Recursively process an object, stripping arrays within diff context
    and replacing them with element count strings.
    
    Args:
        obj: The object to process (dict, list, or primitive)
        in_diff_context: Whether we're currently within a diff field context
        
    Returns:
        The processed object with arrays stripped in diff context
    """
    if isinstance(obj, dict):
        result = {}
        for key, value in obj.items():
            # Check if we're entering a diff context
            is_diff_field = (key == "diff")
            new_context = in_diff_context or is_diff_field
            
            result[key] = count_and_strip_arrays(value, new_context)
        return result
    
    elif isinstance(obj, list):
        if in_diff_context:
            # In diff context, replace array with element count string
            element_count = len(obj)
            return f"<array: {element_count} elements>"
        else:
            # Outside diff context, process array elements normally
            return [count_and_strip_arrays(item, in_diff_context) for item in obj]
    
    else:
        # Primitive values (string, int, bool, etc.) - return as-is
        return obj


def process_document(doc: Dict[str, Any]) -> Dict[str, Any]:
    """
    Process a single oplog document, stripping arrays within diff fields
    and adding a total nested element count.
    
    Args:
        doc: The document to process
        
    Returns:
        The processed document with _diffElementCount field
    """
    # First, count total nested elements within diff fields
    total_diff_elements = count_nested_elements(doc)
    
    # Then process the document (strip arrays)
    processed_doc = count_and_strip_arrays(doc)
    
    # Add the total count field at the top level
    if total_diff_elements > 0:
        processed_doc['_diffElementCount'] = total_diff_elements
    
    return processed_doc


def main():
    parser = argparse.ArgumentParser(description='Strip array elements from MongoDB oplog diff fields')
    parser.add_argument('--dry-run', action='store_true', 
                       help='Show what would be changed without modifying the database')
    parser.add_argument('--database', default='local',
                       help='Database name (default: local)')
    parser.add_argument('--collection', default='oplog.oplog',
                       help='Collection name (default: oplog.oplog)')
    parser.add_argument('--limit', type=int, default=None,
                       help='Limit number of documents to process')
    parser.add_argument('--verbose', action='store_true',
                       help='Show detailed processing information')
    parser.add_argument('--uri', default='mongodb://localhost:27017',
                       help='MongoDB connection URI (default: mongodb://localhost:27017)')
    
    args = parser.parse_args()
    
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    
    # Connect to MongoDB
    logger.info(f"Connecting to MongoDB at {args.uri}")
    client = MongoClient(args.uri)
    
    try:
        # Test connection
        client.admin.command('ping')
        logger.info("Successfully connected to MongoDB")
    except Exception as e:
        logger.error(f"Failed to connect to MongoDB: {e}")
        return 1
    
    db = client[args.database]
    collection = db[args.collection]
    
    # Build query - only process update operations with diff fields
    query = {
        "op": "u",
        "o.diff": {"$exists": True}
    }
    
    # Get document count
    total_docs = collection.count_documents(query)
    logger.info(f"Found {total_docs} update documents with diff fields in {args.database}.{args.collection}")
    
    if total_docs == 0:
        logger.info("No documents to process")
        return 0
    
    if args.limit:
        total_docs = min(total_docs, args.limit)
        logger.info(f"Processing limited to {total_docs} documents")
    
    # Process documents
    processed = 0
    modified = 0
    
    cursor = collection.find(query)
    if args.limit:
        cursor = cursor.limit(args.limit)
    
    for doc in cursor:
        processed += 1
        
        if args.verbose and processed % 1000 == 0:
            logger.debug(f"Processed {processed}/{total_docs} documents")
        
        original_doc = doc.copy()
        processed_doc = process_document(doc)
        
        # Check if document was actually modified
        if processed_doc != original_doc:
            modified += 1
            
            if args.dry_run:
                if args.verbose:
                    element_count = processed_doc.get('_diffElementCount', 0)
                    logger.debug(f"Would modify document {doc['_id']} (diff elements: {element_count})")
                    logger.debug(f"Original diff: {original_doc.get('o', {}).get('diff', 'None')}")
                    logger.debug(f"New diff: {processed_doc.get('o', {}).get('diff', 'None')}")
            else:
                # Replace the document
                try:
                    collection.replace_one({"_id": doc["_id"]}, processed_doc)
                    if args.verbose:
                        logger.debug(f"Modified document {doc['_id']}")
                except Exception as e:
                    logger.error(f"Failed to update document {doc['_id']}: {e}")
        
        # Progress reporting
        if processed % 10000 == 0:
            logger.info(f"Progress: {processed}/{total_docs} processed, {modified} modified")
    
    # Final summary
    action = "Would modify" if args.dry_run else "Modified"
    logger.info(f"Complete: {processed} documents processed, {modified} {action.lower()}")
    logger.info(f"{action} {modified}/{processed} documents ({100*modified/processed:.1f}%)")
    
    client.close()
    return 0


if __name__ == "__main__":
    exit(main())