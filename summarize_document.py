#!/usr/bin/env python3
"""
MongoDB Document Structure Summarizer

This script queries a specific document by _id and recursively summarizes
all arrays and nested structures, showing element counts and sizes similar
to the oplog analyzer output.

Usage:
    python summarize_document.py --id ID --database DB --collection COLL [options]

Options:
    --id ID              Document _id to query (required)
    --database DB        Database name (required)  
    --collection COLL    Collection name (required)
    --uri URI            MongoDB connection URI (default: mongodb://localhost:27017)
    --verbose            Show detailed analysis
    --max-depth N        Maximum recursion depth (default: 10)
"""

import argparse
import json
import sys
from pymongo import MongoClient
import logging
from typing import Any, Dict, List, Union, Tuple
from bson import ObjectId

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def format_size(size_bytes: int) -> str:
    """Format byte size in human readable format."""
    if size_bytes < 1024:
        return f"{size_bytes} bytes"
    elif size_bytes < 1024 * 1024:
        return f"{size_bytes / 1024:.1f} KB"
    elif size_bytes < 1024 * 1024 * 1024:
        return f"{size_bytes / (1024 * 1024):.1f} MB"
    else:
        return f"{size_bytes / (1024 * 1024 * 1024):.1f} GB"


def calculate_bson_size(obj: Any) -> int:
    """
    Estimate BSON size of an object by converting to JSON and adding BSON overhead.
    This is an approximation since we don't have access to actual BSON encoding.
    """
    try:
        json_str = json.dumps(obj, default=str)
        # BSON typically adds about 10-20% overhead for type information and structure
        return int(len(json_str.encode('utf-8')) * 1.15)
    except:
        return 0


def count_elements_and_size(obj: Any, max_depth: int = 10, current_depth: int = 0) -> Tuple[int, int]:
    """
    Recursively count elements and calculate size of an object.
    
    Args:
        obj: The object to analyze
        max_depth: Maximum recursion depth
        current_depth: Current recursion depth
        
    Returns:
        Tuple of (element_count, size_in_bytes)
    """
    if current_depth >= max_depth:
        return 0, 0
    
    if isinstance(obj, dict):
        total_elements = 0
        total_size = 0
        
        for key, value in obj.items():
            total_elements += 1  # Count the field itself
            elem_count, elem_size = count_elements_and_size(value, max_depth, current_depth + 1)
            total_elements += elem_count
            total_size += elem_size
        
        # Add size for the dict structure itself
        total_size += calculate_bson_size({k: None for k in obj.keys()})
        return total_elements, total_size
    
    elif isinstance(obj, list):
        total_elements = len(obj)  # Count all array elements
        total_size = 0
        
        for item in obj:
            elem_count, elem_size = count_elements_and_size(item, max_depth, current_depth + 1)
            total_elements += elem_count
            total_size += elem_size
        
        # Add size for the array structure itself
        total_size += len(obj) * 4  # Rough estimate for array overhead
        return total_elements, total_size
    
    else:
        # Primitive value
        size = calculate_bson_size(obj)
        return 0, size  # Don't count primitives as additional elements


def summarize_structure(obj: Any, path: str = "", max_depth: int = 10, current_depth: int = 0, verbose: bool = False) -> str:
    """
    Create a summary string for nested structures similar to oplog output.
    
    Args:
        obj: The object to summarize
        path: Current path in the object
        max_depth: Maximum recursion depth
        current_depth: Current recursion depth
        verbose: Whether to show detailed information
        
    Returns:
        Summary string
    """
    if current_depth >= max_depth:
        return f"<max depth reached>"
    
    if isinstance(obj, dict):
        if not obj:
            return "<empty object>"
        
        field_count = len(obj)
        total_elements, total_size = count_elements_and_size(obj, max_depth, current_depth)
        
        if verbose and current_depth < 3:  # Show details for shallow objects
            summary = f"<doc: {field_count} fields, {total_elements} total elements, {format_size(total_size)}>"
            
            # Show field breakdown for top-level objects
            if current_depth <= 1 and field_count <= 10:
                field_summaries = []
                for key, value in list(obj.items())[:5]:  # Limit to first 5 fields
                    field_summary = summarize_structure(value, f"{path}.{key}" if path else key, 
                                                      max_depth, current_depth + 1, False)
                    field_summaries.append(f"  {key}: {field_summary}")
                
                if field_count > 5:
                    field_summaries.append(f"  ... and {field_count - 5} more fields")
                
                summary += "\n" + "\n".join(field_summaries)
        else:
            summary = f"<doc: {field_count} fields, {total_elements} total elements, {format_size(total_size)}>"
        
        return summary
    
    elif isinstance(obj, list):
        if not obj:
            return "<empty array>"
        
        array_length = len(obj)
        total_elements, total_size = count_elements_and_size(obj, max_depth, current_depth)
        
        # Sample first few elements to show type
        sample_types = set()
        for item in obj[:3]:
            if isinstance(item, dict):
                sample_types.add("object")
            elif isinstance(item, list):
                sample_types.add("array")
            elif isinstance(item, str):
                sample_types.add("string")
            elif isinstance(item, (int, float)):
                sample_types.add("number")
            else:
                sample_types.add(type(item).__name__)
        
        type_desc = "/".join(sorted(sample_types))
        return f"<array: {array_length} elements ({type_desc}), {total_elements} total elements, {format_size(total_size)}>"
    
    else:
        # Primitive value
        if isinstance(obj, str):
            size = len(obj.encode('utf-8'))
            if len(obj) > 50:
                return f"<string: {len(obj)} chars, {format_size(size)}>"
            else:
                return f'"{obj}"'
        elif isinstance(obj, (int, float)):
            return str(obj)
        elif obj is None:
            return "null"
        else:
            return f"<{type(obj).__name__}: {format_size(calculate_bson_size(obj))}>"


def parse_id_value(id_str: str) -> Any:
    """
    Parse the _id value, handling ObjectId, strings, and other formats.
    """
    # Try ObjectId first
    try:
        if len(id_str) == 24 and all(c in '0123456789abcdefABCDEF' for c in id_str):
            return ObjectId(id_str)
    except:
        pass
    
    # Try as integer
    try:
        return int(id_str)
    except:
        pass
    
    # Try as float
    try:
        return float(id_str)
    except:
        pass
    
    # Default to string
    return id_str


def main():
    parser = argparse.ArgumentParser(description='Analyze MongoDB document structure by _id')
    parser.add_argument('--id', required=True,
                       help='Document _id to query (required)')
    parser.add_argument('--database', required=True,
                       help='Database name')
    parser.add_argument('--collection', required=True,
                       help='Collection name')
    parser.add_argument('--uri', default='mongodb://localhost:27017',
                       help='MongoDB connection URI (default: mongodb://localhost:27017)')
    parser.add_argument('--verbose', action='store_true',
                       help='Show detailed analysis')
    parser.add_argument('--max-depth', type=int, default=10,
                       help='Maximum recursion depth (default: 10)')
    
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
    
    # Parse the _id value
    doc_id = parse_id_value(args.id)
    logger.info(f"Querying for document with _id: {doc_id} (type: {type(doc_id).__name__})")
    
    # Query for the document
    try:
        doc = collection.find_one({"_id": doc_id})
        if not doc:
            logger.error(f"Document with _id '{args.id}' not found in {args.database}.{args.collection}")
            return 1
    except Exception as e:
        logger.error(f"Error querying document: {e}")
        return 1
    
    logger.info(f"Found document with _id: {doc['_id']}")
    
    # Calculate overall document statistics
    total_elements, total_size = count_elements_and_size(doc, args.max_depth)
    logger.info(f"Document summary: {len(doc)} top-level fields, {total_elements} total elements, {format_size(total_size)}")
    
    print(f"\n=== Document Structure Analysis ===")
    print(f"Database: {args.database}")
    print(f"Collection: {args.collection}")
    print(f"Document _id: {doc['_id']}")
    print(f"Total size: {format_size(total_size)}")
    print(f"Total elements: {total_elements}")
    print(f"Top-level fields: {len(doc)}")
    
    print(f"\n=== Field-by-Field Analysis ===")
    
    for field_name, field_value in doc.items():
        if field_name == '_id':
            continue  # Skip _id field
        
        field_summary = summarize_structure(field_value, field_name, args.max_depth, 0, args.verbose)
        print(f"{field_name}: {field_summary}")
    
    # Show raw document if very verbose
    if args.verbose:
        print(f"\n=== Raw Document (first 1000 chars) ===")
        doc_str = json.dumps(doc, default=str, indent=2)
        if len(doc_str) > 1000:
            print(doc_str[:1000] + "...")
        else:
            print(doc_str)
    
    client.close()
    return 0


if __name__ == "__main__":
    exit(main())